// Package pool joins a durable queue, scaling policy and worker runtime.
// A single event loop owns all worker state. HTTP calls for jobs run outside
// the loop and return a completion fenced by worker UID and attempt ID.
package pool

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"github.com/wals5/scaletozero/internal/endpoint"
	"github.com/wals5/scaletozero/internal/jobs"
	"github.com/wals5/scaletozero/internal/protocol"
	"github.com/wals5/scaletozero/internal/runtime"
	"github.com/wals5/scaletozero/internal/scaling"
)

type Workers interface {
	Status(context.Context, runtime.Instance) (protocol.Status, error)
	Work(context.Context, runtime.Instance, protocol.Task) (protocol.Result, error)
	Drain(context.Context, runtime.Instance) error
	Terminate(context.Context, runtime.Instance) error
}

type Snapshot struct {
	ZeroBlockedReason string    `json:"zero_blocked_reason,omitempty"`
	IdleDeadline      time.Time `json:"idle_deadline,omitzero"`
	UnknownWorkers    []string  `json:"unknown_workers,omitempty"`
	jobs.Counts
	Workers           int       `json:"workers"`
	Target            int       `json:"target"`
	Unavailable       int       `json:"unavailable"`
	Ready             int       `json:"ready"`
	Standby           int       `json:"standby"`
	Draining          int       `json:"draining"`
	AvailableSlots    int       `json:"available_slots"`
	Starting          int       `json:"starting"`
	Maintenance       int       `json:"maintenance"`
	Reduced           int       `json:"reduced"`
	AdmissionBlocked  int       `json:"admission_blocked"`
	Unreachable       int       `json:"unreachable"`
	UnknownActivity   int       `json:"unknown_activity"`
	BlockedReason     string    `json:"blocked_reason,omitempty"`
	InventoryError    string    `json:"inventory_error,omitempty"`
	LastLaunchError   string    `json:"last_launch_error,omitempty"`
	LastLaunchErrorAt time.Time `json:"last_launch_error_at,omitzero"`
	NextLaunchAt      time.Time `json:"next_launch_at,omitzero"`
	CheckedAt         time.Time `json:"checked_at"`  // Last queue check, including inventory failures.
	ObservedAt        time.Time `json:"observed_at"` // Last successful inventory observation.
}

type worker struct {
	instance         runtime.Instance
	status           protocol.Status
	idleSince        time.Time
	unavailableSince time.Time
	firstReady       time.Time
	launchedHere     bool
	active           int // assigned here, including work whose result is being committed
	draining         bool
	terminationAck   bool
	stopping         bool
	reclaimRequested bool
	unreachable      bool
	ctx              context.Context
	cancel           context.CancelFunc
}

type Controller struct {
	store    *jobs.Store
	service  *endpoint.Manager
	stopped  chan stopResult
	retiring int
	runtime  runtime.Runtime
	standby  runtime.Standby
	client   Workers
	policy   scaling.Policy
	interval time.Duration
	workers  map[string]*worker
	creating string
	launch   launchBackoff
	done     chan completion
	wg       sync.WaitGroup
	latest   atomic.Pointer[Snapshot]
}

func New(store *jobs.Store, r runtime.Runtime, client Workers, p scaling.Policy, interval time.Duration) (*Controller, error) {
	if store == nil {
		return nil, errors.New("job store required")
	}
	return newController(store, nil, r, client, p, interval)
}

func newController(store *jobs.Store, service *endpoint.Manager, r runtime.Runtime, client Workers, p scaling.Policy, interval time.Duration) (*Controller, error) {
	if p.StartupTimeout == 0 {
		p.StartupTimeout = time.Minute
	}
	if err := p.Validate(); err != nil {
		return nil, err
	}
	if interval <= 0 {
		return nil, errors.New("poll interval must be positive")
	}
	standby, _ := r.(runtime.Standby)
	if p.StandbyAfter > 0 && standby == nil {
		return nil, errors.New("this runtime does not support standby")
	}
	return &Controller{
		store: store, service: service, stopped: make(chan stopResult), runtime: r, standby: standby, client: client, policy: p, interval: interval,
		workers: make(map[string]*worker), done: make(chan completion),
	}, nil
}

// NewService uses ephemeral demand instead of a persistent job store.
func NewService(m *endpoint.Manager, r runtime.Runtime, client Workers, p scaling.Policy, interval time.Duration) (*Controller, error) {
	if m == nil {
		return nil, errors.New("service endpoint required")
	}
	return newController(nil, m, r, client, p, interval)
}

func (c *Controller) demand() (jobs.Counts, error) {
	if c.service == nil {
		return c.store.Counts()
	}
	q, r := c.service.Counts()
	return jobs.Counts{Queued: q, Running: r}, nil
}

func (c *Controller) Snapshot() Snapshot {
	if s := c.latest.Load(); s != nil {
		view := *s
		// A request can arrive between inventory reads, including while a
		// client is waiting for zero. Never hide fresh demand behind stale zero.
		if c.service != nil && view.Workers == 0 {
			view.Counts, _ = c.demand()
			view.Target = c.policy.Target(view.Queued, view.Running)
			if view.Queued > 0 && view.ZeroBlockedReason == "" {
				view.ZeroBlockedReason = "pending"
			}
		}
		return view
	}
	return Snapshot{}
}

// step reports whether unresolved demand or shutdown needs a prompt recheck.
func (c *Controller) step(ctx context.Context, clock func() time.Time) (bool, error) {
	now := clock()
	instances, err := c.runtime.List(ctx)
	if err != nil {
		for _, w := range c.workers {
			w.idleSince = time.Time{}
			w.reclaimRequested = false
		}
		slog.Warn("cannot list workers", "error", err)
		view := c.Snapshot()
		view.InventoryError = summary(err)
		view.BlockedReason = "inventory_unavailable"
		view.IdleDeadline = time.Time{}
		view.ZeroBlockedReason = "inventory_unavailable"
		view.AvailableSlots = 0
		view.Counts, err = c.demand()
		if err != nil {
			return false, err
		}
		view.Target = c.policy.Target(view.Queued, view.Running)
		c.publish(view, clock())
		return view.Queued > 0 || c.policy.WarmWorkers > 0 || len(c.workers) > 0, nil
	}
	c.observe(ctx, instances, now)
	counts, err := c.demand()
	if err != nil {
		return false, err
	}
	view := Snapshot{Counts: counts, Workers: len(c.workers), ObservedAt: now}
	// Fill open slots before taking a whole worker from the warm reserve.
	for _, busy := range []bool{true, false} {
		for _, w := range c.workers {
			if view.Queued == 0 {
				break
			}
			if !w.accepting() || !w.fullSize() || w.busy() != busy {
				continue
			}
			if err := c.dispatch(ctx, w, &view.Counts); err != nil {
				return false, err
			}
		}
	}
	if c.service != nil {
		view.Queued, _ = c.service.Counts()
		view.Running = 0
		for _, w := range c.workers {
			view.Running += w.active
		}
	}
	view.Target = c.policy.Target(view.Queued, view.Running)
	pending := c.reconcileCapacity(ctx, &view, clock)
	c.publish(view, clock())
	return pending, nil
}
