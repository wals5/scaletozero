package vmruntime

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"time"

	"github.com/wals5/scaletozero/internal/protocol"
	"github.com/wals5/scaletozero/internal/scaling/pressure"
	"github.com/wals5/scaletozero/internal/vm/network"
	"github.com/wals5/scaletozero/internal/vm/qmp"
)

// PressureStatus is a copy of the last measured active sample. State identifies
// stale data, so inventory reads never need to compete for a monitor command.
type PressureStatus struct {
	Size
	State        string    `json:"state"`
	Reason       string    `json:"reason,omitempty"`
	ObservedAt   time.Time `json:"observed_at"`
	CPUPercent   int       `json:"cpu_percent"`
	AvailableMiB int64     `json:"available_mib"`
	FreeMiB      int64     `json:"free_mib"`
	DirectScans  uint64    `json:"direct_scans"`
	OOMKills     uint64    `json:"oom_kills"`
	MemoryAlerts uint64    `json:"memory_alerts"`
	Changes      uint64    `json:"changes"`
	Failures     uint64    `json:"failures"`
	LastAction   string    `json:"last_action,omitempty"`
	ChangedAt    time.Time `json:"changed_at"`
}

type autoControl struct {
	cancel    context.CancelFunc
	done      chan struct{}
	revision  uint64 // changed under Runtime.mu by other maintenance operations
	stats     PressureStatus
	memoryMiB int64 // last verified size, owned by the sampler
}

// Each VM owns its sampling lifetime. A slow monitor cannot block dispatch,
// unrelated guests, or the pool reconciliation interval.
func (r *Runtime) startPressure(m *machine, p pressure.Policy) {
	ctx, cancel := context.WithCancel(context.Background())
	m.auto = &autoControl{cancel: cancel, done: make(chan struct{}), stats: PressureStatus{State: "waiting", CPUPercent: -1}}
	go func() {
		defer close(m.auto.done)
		var history pressure.History
		var seen uint64
		next := time.Now().Add(p.Interval)
		for ctx.Err() == nil {
			until, stop := context.WithDeadline(ctx, next)
			if !r.waitAlert(until, m, p) {
				<-until.Done()
			}
			stop()
			if ctx.Err() != nil {
				return
			}
			next = time.Now().Add(p.Interval)
			r.observePressure(ctx, m, p, &history, &seen)
		}
	}()
}

// An unsupported agent or a lost reply leaves the original timer intact.
// No controller-side operation lock is held during the subscription. The
// normal sampler verifies identity, workload and actual memory before acting.
func (r *Runtime) waitAlert(ctx context.Context, m *machine, p pressure.Policy) bool {
	mb := m.auto.memoryMiB
	if mb == 0 || mb >= p.Max.MemoryMiB || p.Interval <= 500*time.Millisecond {
		return false
	}
	r.mu.Lock()
	listen := m.reduced && !m.standby && m.auto.stats.State != "idle"
	r.mu.Unlock()
	if !listen {
		return false
	}
	url := fmt.Sprintf("http://%s/memory-pressure?below_mib=%d", m.gw.Address(network.Resources), max(96, mb/6))
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return false
	}
	req.Header.Set("Authorization", "Bearer "+m.spec.Guest.Token)
	req.Header.Set(protocol.WorkerIDHeader, m.instance.ID)
	client := http.Client{Transport: &http.Transport{DisableKeepAlives: true}, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	res, err := client.Do(req)
	if err != nil {
		return false
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		return false
	}
	r.mu.Lock()
	m.auto.stats.MemoryAlerts++
	r.mu.Unlock()
	return true
}

func (m *machine) stopPressure() {
	if m.auto != nil {
		m.auto.cancel()
		<-m.auto.done
	}
}

func (r *Runtime) observePressure(ctx context.Context, m *machine, p pressure.Policy, h *pressure.History, seen *uint64) {
	r.mu.Lock()
	if r.closed || (m.operation != "" && m.operation != "inspect") || m.current().Exited || m.standby || m.current().Retire {
		m.auto.stats.State = "paused"
		h.Reset()
		r.mu.Unlock()
		return
	}
	revision, version := m.auto.revision, m.dispatchVersion
	r.mu.Unlock()
	if *seen != revision {
		h.Changed(time.Now(), p)
		*seen = revision
	}

	// Obtain activity first. No QMP traffic or operation slot is needed for
	// idle or booting guests. Recheck identity and maintenance afterwards.
	probe, cancel := context.WithTimeout(ctx, min(5*time.Second, max(time.Second, 2*p.Interval)))
	defer cancel()
	s, err := r.worker.Status(probe, m.instance)
	r.mu.Lock()
	if err == nil && s.Active != nil && *s.Active > 0 && m.operation == "inspect" {
		err = r.waitReadLocked(probe, m)
	}
	switch {
	case err != nil || s.Phase != protocol.Ready || s.Active == nil:
		m.auto.stats.State, m.auto.stats.Reason = "unavailable", "supervisor activity unavailable"
	case *s.Active == 0:
		m.auto.stats.State = "idle"
	case revision != m.auto.revision || s.AdmissionBlocked || !m.canAdjust(version, *s.Active):
		m.auto.stats.State = "paused"
	default:
		if _, err := r.beginLocked(m.instance.ID, m.instance.UID, "sample"); err == nil {
			r.mu.Unlock()
			defer r.end(m)
			r.sampleActive(ctx, probe, m, p, h, s, version)
			return
		}
		m.auto.stats.State = "paused"
	}
	r.mu.Unlock()
	h.Reset()
}

// Called with Runtime.mu held. A claim can precede its /work admission.
func (m *machine) canAdjust(version uint64, active int) bool {
	return m.dispatchVersion == version && m.requests <= active
}

func (r *Runtime) sampleActive(ctx, probe context.Context, m *machine, p pressure.Policy, h *pressure.History, status protocol.Status, version uint64) {
	c := monitor(m.running)
	sample, err := readPressure(probe, m, c, status)
	if err != nil || !sample.Valid(p.Max) {
		h.Reset()
		r.mu.Lock()
		m.auto.stats.State, m.auto.stats.Reason = "unavailable", "invalid capacity or incomplete supervisor admission count"
		if err != nil {
			m.auto.stats.Reason = err.Error()
		}
		r.mu.Unlock()
		return
	}
	m.auto.memoryMiB = sample.MemoryMiB
	d := h.Observe(p, sample)
	r.mu.Lock()
	stats := &m.auto.stats
	if !m.canAdjust(version, sample.Active) {
		h.Reset()
		stats.State = "paused"
		r.mu.Unlock()
		return
	}
	stats.State = "watching"
	stats.Size, stats.ObservedAt, stats.CPUPercent = Size(sample.Size), sample.At, d.CPUPercent
	stats.AvailableMiB, stats.FreeMiB = sample.AvailableMiB, sample.FreeMiB
	stats.DirectScans, stats.OOMKills = sample.DirectScans, sample.OOMKills
	if d.Action == "" {
		r.mu.Unlock()
		return
	}
	m.operation = "adjust"
	stats.State = "adjusting"
	r.mu.Unlock()

	err = r.adjustActive(ctx, m, c, p, sample, d)
	now := time.Now()
	if err == nil {
		m.auto.memoryMiB = d.Target.MemoryMiB
		h.Applied(now, p, sample, d.Target)
	} else {
		h.Failed(now, p, sample, d.Action)
	}
	r.mu.Lock()
	if err != nil {
		stats.Failures++
		stats.State = "deferred"
		// An uncertain change must be verified before a subsequent claim.
		m.reduced = true
	} else {
		stats.Changes++
		stats.ChangedAt, stats.LastAction = now, d.Action
		stats.State = "settling"
		m.reduced = d.Target != p.Max
	}
	r.mu.Unlock()
	if err != nil {
		slog.Warn("active resize deferred", "worker", m.instance.ID, "action", d.Action, "error", err)
	} else {
		slog.Info("active resize verified", "worker", m.instance.ID, "action", d.Action, "cpus", d.Target.CPUs, "memory_mib", d.Target.MemoryMiB)
	}
}

func readPressure(ctx context.Context, m *machine, c *qmp.Client, status protocol.Status) (pressure.Sample, error) {
	g, err := m.guest(ctx, 0)
	if err != nil {
		return pressure.Sample{}, errors.New("guest resources unavailable")
	}
	v := g.Pressure
	if v == nil || status.Active == nil || status.Phase != protocol.Ready {
		return pressure.Sample{}, errors.New("missing Linux pressure counters or active work status")
	}
	mem, err := c.Memory(ctx)
	if err != nil {
		return pressure.Sample{}, errors.New("QMP balloon measurement unavailable")
	}
	if mem%mib != 0 {
		return pressure.Sample{}, errors.New("balloon in transition")
	}
	return pressure.Sample{
		Size: pressure.Size{CPUs: g.CPUs, MemoryMiB: mem / mib},
		At:   time.Now(), Active: *status.Active, Admissions: status.Admissions,
		BusyTicks: v.BusyTicks, TotalTicks: v.TotalTicks, FreeMiB: v.FreeMiB, AvailableMiB: g.AvailableMiB,
		DirectScans: v.DirectScans, OOMKills: v.OOMKills,
	}, nil
}
