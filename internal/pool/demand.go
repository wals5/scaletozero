package pool

import (
	"context"
	"errors"
	"time"

	"github.com/wals5/scaletozero/internal/endpoint"
	"github.com/wals5/scaletozero/internal/jobs"
	"github.com/wals5/scaletozero/internal/runtime"
	"github.com/wals5/scaletozero/internal/scaling"
)

// A pool has exactly one source. Keep live leases out of the retry path.
type demandSource struct {
	store   *jobs.Store
	service *endpoint.Manager
}

func New(store *jobs.Store, r runtime.Runtime, client Workers, p scaling.Policy, interval time.Duration) (*Controller, error) {
	if store == nil {
		return nil, errors.New("job store required")
	}
	return newController(demandSource{store: store}, r, client, p, interval)
}

func NewService(m *endpoint.Manager, r runtime.Runtime, client Workers, p scaling.Policy, interval time.Duration) (*Controller, error) {
	if m == nil {
		return nil, errors.New("service endpoint required")
	}
	return newController(demandSource{service: m}, r, client, p, interval)
}

func (d demandSource) changes() <-chan struct{} {
	if d.service != nil {
		return d.service.Changes()
	}
	return d.store.Submitted()
}

func (d demandSource) close() {
	if d.service != nil {
		d.service.Close()
	}
}

func (d demandSource) counts(workers map[string]*worker) (jobs.Counts, error) {
	if d.service == nil {
		return d.store.Counts()
	}
	queued, running := d.service.Counts()
	if workers != nil {
		// A caller can disconnect before the engine returns. Account for both
		// observations, including when sizing the pool after a disconnect.
		active := 0
		for uid, w := range workers {
			w.active = d.service.Active(uid)
			if w.status.Active != nil {
				w.active = max(w.active, *w.status.Active)
			}
			active += w.active
		}
		running = max(running, active)
	}
	return jobs.Counts{Queued: queued, Running: running}, nil
}

// Snapshot is also called from HTTP handlers. Refresh live demand at zero
// without touching the event loop's mutable worker map.
func (d demandSource) refreshZero(view *Snapshot, p scaling.Policy) {
	if d.service != nil && view.Workers == 0 {
		view.Counts, _ = d.counts(nil)
		view.Target = p.Target(view.Queued, view.Running)
		if view.Queued > 0 && view.ZeroBlockedReason == "" {
			view.ZeroBlockedReason = "pending"
		}
	}
}

// On success the lease or the job RPC owns release. On cancellation or
// failure the dispatcher still owns it.
func (c *Controller) assign(ctx context.Context, w *worker, release func()) (bool, error) {
	i := w.instance
	if m := c.source.service; m != nil {
		return m.Assign(i.UID, i.ID, i.URL, release), nil
	}
	t, ok, err := c.source.store.Claim(i.ID)
	if err != nil || !ok {
		return false, err
	}
	c.wg.Add(1)
	go func() {
		defer c.wg.Done()
		result, err := c.client.Work(w.ctx, i, t)
		release()
		select {
		case c.done <- completion{uid: i.UID, task: t, result: result, err: err}:
		case <-ctx.Done():
		}
	}()
	return true, nil
}
