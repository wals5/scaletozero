package vmruntime

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"time"

	"github.com/wals5/scaletozero/internal/protocol"
	"github.com/wals5/scaletozero/internal/scaling/pressure"
	"github.com/wals5/scaletozero/internal/vm/guest"
	"github.com/wals5/scaletozero/internal/vm/network"
	"github.com/wals5/scaletozero/internal/vm/node"
	"github.com/wals5/scaletozero/internal/vm/qmp"
)

const mib = 1 << 20

type Size pressure.Size
type Resources struct {
	Size
	AvailableMiB int64 `json:"available_mib"`
}

func (r *Runtime) Resources(ctx context.Context, id, uid string) (Resources, error) {
	m, err := r.begin(ctx, id, uid, "inspect")
	if err != nil {
		return Resources{}, err
	}
	defer r.end(m)
	return resources(ctx, m, monitor(m.running))
}

func resources(ctx context.Context, m *machine, c *qmp.Client) (Resources, error) {
	g, err := m.guest(ctx, 0)
	if err != nil {
		return Resources{}, err
	}
	mem, err := c.Memory(ctx)
	if err != nil {
		return Resources{}, err
	}
	return Resources{Size{g.CPUs, mem / mib}, g.AvailableMiB}, nil
}

func (m *machine) guest(ctx context.Context, cpus int) (guest.Resources, error) {
	var out guest.Resources
	method := "GET"
	var b bytes.Buffer
	if cpus > 0 {
		method = "PUT"
		fmt.Fprintf(&b, `{"cpus":%d}`, cpus)
	}
	req, err := http.NewRequestWithContext(ctx, method, "http://"+m.gw.Address(network.Resources)+"/resources", &b)
	if err != nil {
		return out, err
	}
	req.Header.Set("Authorization", "Bearer "+m.spec.Guest.Token)
	req.Header.Set(protocol.WorkerIDHeader, m.instance.ID)
	req.Header.Set("Content-Type", "application/json")
	client := http.Client{Timeout: 10 * time.Second, Transport: &http.Transport{DisableKeepAlives: true}, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	resp, err := client.Do(req)
	if err != nil {
		return out, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != 200 {
		return out, fmt.Errorf("guest agent HTTP %d", resp.StatusCode)
	}
	err = json.NewDecoder(io.LimitReader(resp.Body, 4096)).Decode(&out)
	if err != nil || out.CPUs < 1 || out.AvailableMiB < 0 {
		return out, errors.New("invalid guest resource sample")
	}
	return out, nil
}

func (s Size) valid(ceiling Size) bool {
	return s.CPUs >= 1 && s.CPUs <= ceiling.CPUs && s.MemoryMiB >= node.MinMemoryMiB && s.MemoryMiB <= ceiling.MemoryMiB
}

func checkSize(request Size, ceiling Size, now Resources) error {
	if !request.valid(ceiling) {
		return ErrTarget
	}
	// Preserve both an absolute reserve and 20% headroom after reclaim.
	if delta := now.MemoryMiB - request.MemoryMiB; delta > 0 && now.AvailableMiB-delta < max(96, request.MemoryMiB/5) {
		return fmt.Errorf("%w: insufficient guest headroom", ErrConflict)
	}
	return nil
}

func checkActivity(p *pressure.Policy, target Size, active, requests int, idleOnly bool) error {
	if requests > active {
		return fmt.Errorf("%w: work is still in transit", ErrConflict)
	}
	if active > 0 {
		if idleOnly {
			return fmt.Errorf("%w: active work blocks reclaim", ErrConflict)
		}
		if p != nil && target.CPUs < p.Min.CPUs {
			return fmt.Errorf("%w: below the active CPU minimum", ErrConflict)
		}
	}
	return nil
}

func setMemory(ctx context.Context, c *qmp.Client, target int64) error {
	if err := c.Balloon(ctx, target*mib); err != nil {
		return err
	}
	return poll(ctx, func() (bool, error) {
		actual, err := c.Memory(ctx)
		return actual == target*mib, err
	})
}

// Resize changes Linux CPU availability and virtio balloon pressure inside a
// fixed migratable machine topology. Always report measured values.
func (r *Runtime) Resize(ctx context.Context, id, uid string, target Size) (Resources, error) {
	m, err := r.begin(ctx, id, uid, "resize")
	if err != nil {
		return Resources{}, err
	}
	defer r.end(m)
	return r.resize(ctx, m, target, false)
}

func (r *Runtime) resize(ctx context.Context, m *machine, target Size, idleOnly bool) (Resources, error) {
	ctx, cancel := context.WithTimeout(ctx, 45*time.Second)
	defer cancel()
	c := monitor(m.running)
	before, err := resources(ctx, m, c)
	if err != nil {
		return Resources{}, err
	}
	if idleOnly && m.auto != nil {
		// Going idle must never grow an already smaller VM.
		target = Size{min(target.CPUs, before.CPUs), min(target.MemoryMiB, before.MemoryMiB)}
	}
	if err := checkSize(target, Size{m.spec.CPUs, m.spec.MemoryMiB}, before); err != nil {
		return Resources{}, err
	}
	status, err := r.worker.Status(ctx, m.instance)
	if err != nil {
		return Resources{}, err
	}
	if status.Phase != protocol.Ready || status.Active == nil {
		return Resources{}, ErrConflict
	}
	idleOnly = idleOnly || before.MemoryMiB > target.MemoryMiB
	r.mu.Lock()
	requests := m.requests
	r.mu.Unlock()
	if err := checkActivity(r.config.Pressure, target, *status.Active, requests, idleOnly); err != nil {
		return Resources{}, err
	}
	release, err := r.reserve(ctx, m, idleOnly)
	if err != nil {
		return Resources{}, err
	}
	defer release()
	memChange, cpuChange := target.MemoryMiB != before.MemoryMiB, target.CPUs != before.CPUs
	if memChange || cpuChange {
		r.changing(m)
	}
	if memChange {
		err = setMemory(ctx, c, target.MemoryMiB)
	}
	if err == nil && cpuChange {
		_, err = m.guest(ctx, target.CPUs)
	}
	if err == nil {
		var after Resources
		after, err = resources(ctx, m, c)
		if err == nil && after.Size == target {
			r.mu.Lock()
			m.manualLowRAM = m.auto == nil && after.MemoryMiB < m.spec.MemoryMiB
			if r.config.IdleSize != (Size{}) || m.auto != nil {
				small := after.Size != (Size{m.spec.CPUs, m.spec.MemoryMiB})
				m.standby = small && (m.auto == nil || *status.Active == 0)
				m.reduced = small && !m.standby
				m.retryAt = time.Time{}
				m.restoreFailures = 0
			}
			r.mu.Unlock()
			return after, nil
		}
		if err == nil {
			err = errors.New("resize did not converge")
		}
	}
	rollback, stop := context.WithTimeout(context.Background(), 15*time.Second)
	defer stop()
	var undo error
	// A growth failure can be ambiguous. Never reclaim extra memory
	// that a running task may already be using.
	if memChange && (target.MemoryMiB < before.MemoryMiB || idleOnly) {
		undo = setMemory(rollback, c, before.MemoryMiB)
	}
	if cpuChange {
		_, cpuErr := m.guest(rollback, before.CPUs)
		undo = errors.Join(undo, cpuErr)
	}
	if undo != nil && (r.config.IdleSize != (Size{}) || m.auto != nil) {
		// Unknown capacity must be restored and verified before admission.
		r.mu.Lock()
		m.standby = true
		r.mu.Unlock()
	}
	return Resources{}, errors.Join(err, undo)
}
