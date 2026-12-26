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
	jobs.Counts
	Workers     int       `json:"workers"`
	Target      int       `json:"target"`
	Unavailable int       `json:"unavailable"`
	Ready       int       `json:"ready"`
	Standby     int       `json:"standby"`
	Draining    int       `json:"draining"`
	ObservedAt  time.Time `json:"observed_at"`
}

type worker struct {
	instance         runtime.Instance
	status           protocol.Status
	idleSince        time.Time
	unavailableSince time.Time
	active           int // assigned here, including work whose result is being committed
	draining         bool
	terminationAck   bool
	reclaimRequested bool
	unreachable      bool
	ctx              context.Context
	cancel           context.CancelFunc
}

type Controller struct {
	store    *jobs.Store
	runtime  runtime.Runtime
	standby  runtime.Standby
	client   Workers
	policy   scaling.Policy
	interval time.Duration
	workers  map[string]*worker
	creating string
	done     chan completion
	wg       sync.WaitGroup
	latest   atomic.Pointer[Snapshot]
}

func New(store *jobs.Store, r runtime.Runtime, client Workers, p scaling.Policy, interval time.Duration) (*Controller, error) {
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
		store: store, runtime: r, standby: standby, client: client, policy: p, interval: interval,
		workers: make(map[string]*worker), done: make(chan completion),
	}, nil
}

func (c *Controller) Snapshot() Snapshot {
	if s := c.latest.Load(); s != nil {
		return *s
	}
	return Snapshot{}
}

// step reports whether unresolved demand or shutdown needs a prompt recheck.
func (c *Controller) step(ctx context.Context, now time.Time) (bool, error) {
	instances, err := c.runtime.List(ctx)
	if err != nil {
		for _, w := range c.workers {
			w.idleSince = time.Time{}
			w.reclaimRequested = false
		}
		slog.Warn("cannot list workers", "error", err)
		counts, err := c.store.Counts()
		return counts.Queued > 0 || c.policy.WarmWorkers > 0 || len(c.workers) > 0, err
	}
	c.observe(ctx, instances)
	counts, err := c.store.Counts()
	if err != nil {
		return false, err
	}
	view := Snapshot{
		Counts: counts, Target: c.policy.Target(counts.Queued, counts.Running),
		Workers: len(c.workers), ObservedAt: now,
	}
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
	pending := c.reconcileCapacity(ctx, &view)
	c.latest.Store(&view)
	return pending, nil
}
