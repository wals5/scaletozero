package vmruntime

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"time"

	"github.com/wals5/scaletozero/internal/protocol"
	"github.com/wals5/scaletozero/internal/runtime"
	"github.com/wals5/scaletozero/internal/vm/guest"
	"github.com/wals5/scaletozero/internal/vm/network"
	"github.com/wals5/scaletozero/internal/vm/node"
	"github.com/wals5/scaletozero/internal/vm/snapshot"
)

const (
	coldBoot        = "cold"
	buildTemplate   = "template"
	restoreTemplate = "snapshot"
	coldFallback    = "fallback"
)

// The controller owns one immutable image for this exact pool configuration.
// Runtime.mu guards publication. Only the first guest writes the image.
// Concurrent demand during capture gets ordinary cold workers.
type template struct {
	failure         string
	image           *snapshot.Image
	id, mac         string
	ready, disabled bool
	users           int // scheduled or in-flight captures and restores
}

func (t *template) plan(spec *node.Spec) string {
	switch {
	case t == nil:
		return coldBoot
	case t.disabled:
		return coldFallback
	case t.ready:
		spec.Incoming = true
		spec.MAC = t.mac // each clone has a separate Ethernet segment
	case t.id != "":
		return coldBoot
	default:
		t.id, t.mac = protocol.NewID(), spec.MAC
	}
	t.users++
	spec.Guest.Template = true
	spec.Guest.ID = t.id
	if spec.Incoming {
		return restoreTemplate
	}
	return buildTemplate
}

// When a stream fails, new boots bypass the image. Let any concurrent
// readers finish before returning all scratch space to the filesystem.
func (t *template) release() {
	t.users--
	if t.disabled && t.users == 0 {
		if err := t.image.Close(); err != nil {
			slog.Warn("release VM template", "error", err)
		}
		t.image = nil
	}
}

// A starting VM consumes a hard slot. Do not block scheduling on guest boot
// or a large state stream. No claim or other maintenance is allowed until both
// the supervisor and the CPU agent have acknowledged the new identity.
func (r *Runtime) prepareLocked(m *machine) {
	cold := m.startup == coldBoot || m.startup == coldFallback
	m.operation = "prepare"
	if cold {
		m.operation = "boot"
	}
	ctx, cancel := context.WithCancel(context.Background())
	m.cancelBoot = cancel
	// Terminal link loss must also interrupt a blocked image transfer.
	go func() {
		select {
		case <-m.gw.Done():
			cancel()
		case <-ctx.Done():
		}
	}()
	m.done = make(chan struct{})
	go func() {
		defer cancel()
		defer r.end(m)
		if cold {
			// Keep the initial probe off the pool loop until the NIC is up,
			// then hand slow engine starts back to ordinary observation.
			probe, stop := context.WithTimeout(ctx, min(15*time.Second, r.config.StartupTimeout))
			defer stop()
			_ = r.waitReady(probe, m.instance, m.gw.Done(), coldGuest)
			return
		}
		if err := r.prepareTemplate(ctx, m); err != nil {
			slog.Warn("VM template unavailable, switching to cold boot", "worker", m.instance.ID, "startup", m.startup, "error", err)
			// Retire the failed network as well as the guest. Another claim
			// must never inherit a half-restored machine or its port forwards.
			m.gw.Close()
			return
		}
		slog.Info("VM activated", "worker", m.instance.ID, "startup", m.startup, "snapshot_bytes", m.snapshotBytes)
	}()
}

// A template worker stays in maintenance, outside the pool's readiness
// timeout. Apply the configured budget here, including engine initialization,
// the snapshot transfer and verification of the new worker identity.
func (r *Runtime) prepareTemplate(parent context.Context, m *machine) error {
	ctx, cancel := context.WithTimeout(parent, r.config.StartupTimeout)
	defer cancel()
	timing := m.timing
	err := r.captureOrRestore(ctx, m, &timing)
	r.mu.Lock()
	defer r.mu.Unlock()
	if err != nil {
		r.template.disabled = true
		r.template.failure = err.Error()
	} else {
		timing.PreparedUS = time.Since(m.created).Microseconds()
		m.timing = timing
		r.template.ready = true
		m.snapshotBytes = r.template.image.Bytes()
	}
	r.template.release()
	return err
}

func (r *Runtime) captureOrRestore(ctx context.Context, m *machine, timing *StartupTiming) error {
	c := monitor(m.running)
	t := r.template
	start := time.Now()
	if m.startup == buildTemplate {
		unbound := m.instance
		unbound.ID = t.id
		if err := r.waitReady(ctx, unbound, m.gw.Done(), unassignedGuest); err != nil {
			return fmt.Errorf("template readiness: %w", err)
		}
		timing.BootReadyUS = time.Since(start).Microseconds()
		start = time.Now()
		if err := t.image.Capture(ctx, m.running, c); err != nil {
			return fmt.Errorf("capture: %w", err)
		}
		timing.CaptureUS = time.Since(start).Microseconds()
	} else {
		restored, err := t.image.Restore(ctx, m.running, c)
		if err != nil {
			return fmt.Errorf("restore: %w", err)
		}
		timing.Restore = *restored
	}
	start = time.Now()
	if err := m.activate(ctx, t.id); err != nil {
		return fmt.Errorf("activate: %w", err)
	}
	timing.ActivateUS = time.Since(start).Microseconds()
	start = time.Now()
	if err := r.waitReady(ctx, m.instance, m.gw.Done(), activatedGuest); err != nil {
		return fmt.Errorf("activated worker readiness: %w", err)
	}
	timing.ReadyCheckUS = time.Since(start).Microseconds()
	start = time.Now()
	res, err := resources(ctx, m, c)
	timing.CapacityUS = time.Since(start).Microseconds()
	if err != nil {
		return err
	}
	if res.Size != (Size{m.spec.CPUs, m.spec.MemoryMiB}) {
		return errors.New("unexpected template capacity")
	}
	return nil
}

type readinessStage uint8

const (
	coldGuest readinessStage = iota
	unassignedGuest
	activatedGuest
)

func (r *Runtime) waitReady(ctx context.Context, i runtime.Instance, exited <-chan struct{}, stage readinessStage) error {
	// Before the NIC is up a forwarded connection can stall. Activation
	// already proved reachability, so allow a full engine probe immediately.
	var quickUntil time.Time
	if stage != activatedGuest {
		quickUntil = time.Now().Add(4 * time.Second)
	}
	blocked := stage == unassignedGuest
	delay := 50 * time.Millisecond
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-exited:
			return errors.New("VM exited")
		default:
		}
		budget := 5 * time.Second
		if time.Now().Before(quickUntil) {
			budget = 500 * time.Millisecond
		}
		probe, stop := context.WithTimeout(ctx, budget)
		s, err := r.worker.Status(probe, i)
		stop()
		if err == nil {
			if s.Phase != protocol.Starting {
				if s.Phase != protocol.Ready || s.Active == nil || *s.Active != 0 || s.Admissions != 0 || s.AdmissionBlocked != blocked {
					return errors.New("expected a pristine worker with the requested admission state")
				}
				return nil
			}
			// A reachable supervisor may spend minutes starting its engine.
			// Match the pool's probe ceiling without delaying the first try.
			quickUntil = time.Time{}
			delay = min(2*delay, 500*time.Millisecond)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-exited:
			return errors.New("VM exited")
		case <-time.After(delay):
		}
	}
}

func (m *machine) activate(ctx context.Context, templateID string) error {
	client := http.Client{Timeout: 2 * time.Second}
	return poll(ctx, func() (bool, error) {
		data, err := json.Marshal(guest.Activation{ID: m.instance.ID, UnixNano: time.Now().UnixNano()})
		if err != nil {
			return false, err
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://"+m.gw.Address(network.Resources)+"/activate", bytes.NewReader(data))
		if err != nil {
			return false, err
		}
		req.Close = true
		req.Header.Set("Authorization", "Bearer "+m.spec.Guest.Token)
		req.Header.Set(protocol.WorkerIDHeader, templateID)
		req.Header.Set("Content-Type", "application/json")
		resp, err := client.Do(req)
		if err != nil {
			return false, nil
		}
		defer resp.Body.Close()
		if resp.StatusCode >= 500 {
			return false, nil
		}
		if resp.StatusCode != http.StatusNoContent {
			return false, fmt.Errorf("activation HTTP %d", resp.StatusCode)
		}
		return true, nil
	})
}

// TemplateStatus is independent of live workers and survives a scale to zero.
type TemplateStatus struct {
	State string `json:"state"`
	Bytes int64  `json:"bytes,omitempty"`
	Error string `json:"error,omitempty"`
}

func (r *Runtime) TemplateStatus() TemplateStatus {
	r.mu.Lock()
	defer r.mu.Unlock()
	t := r.template
	switch {
	case t == nil:
		return TemplateStatus{State: "off"}
	case t.disabled:
		return TemplateStatus{State: "fallback", Error: t.failure}
	case t.ready:
		return TemplateStatus{State: "ready", Bytes: t.image.Bytes()}
	case t.id != "":
		return TemplateStatus{State: "building"}
	default:
		return TemplateStatus{State: "empty"}
	}
}
