// Package pool joins a durable queue, scaling policy and worker runtime.
// A single event loop owns all worker state. HTTP calls for jobs run outside
// the loop and return a completion fenced by worker UID and attempt ID.
package pool

import (
	"context"
	"errors"
	"fmt"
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

// Run returns on cancellation or a queue error. Unfinished claims remain in
// the database and are recovered by the next exclusive owner.
func (c *Controller) Run(ctx context.Context) error {
	ctx, cancel := context.WithCancel(ctx)
	defer func() { cancel(); c.wg.Wait() }()
	ticker := time.NewTicker(c.interval)
	defer ticker.Stop()
	if err := c.step(ctx, time.Now()); err != nil {
		return err
	}
	for {
		select {
		case <-ctx.Done():
			return nil
		case result := <-c.done:
			if err := c.finish(result); err != nil {
				return fmt.Errorf("commit task: %w", err)
			}
		case <-ticker.C:
			if err := c.step(ctx, time.Now()); err != nil {
				return err
			}
		}
	}
}

func (c *Controller) step(ctx context.Context, now time.Time) error {
	instances, err := c.runtime.List(ctx)
	if err != nil {
		for _, w := range c.workers {
			w.idleSince = time.Time{}
			w.reclaimRequested = false
		}
		slog.Warn("cannot list workers", "error", err)
		return nil
	}
	c.observe(ctx, instances)
	counts, err := c.store.Counts()
	if err != nil {
		return err
	}
	view := Snapshot{
		Counts: counts, Target: c.policy.Target(counts.Queued, counts.Running),
		Workers: len(c.workers), ObservedAt: now,
	}
	for _, w := range c.workers {
		if w.accepting() && !w.instance.Standby && !w.instance.Reduced {
			if err := c.dispatch(ctx, w, &view.Counts); err != nil {
				return err
			}
		}
	}
	c.reconcileCapacity(ctx, &view)
	c.latest.Store(&view)
	return nil
}
