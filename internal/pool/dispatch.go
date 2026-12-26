package pool

import (
	"context"
	"errors"
	"log/slog"

	"github.com/wals5/scaletozero/internal/jobs"
	"github.com/wals5/scaletozero/internal/protocol"
	"github.com/wals5/scaletozero/internal/runtime"
)

type completion struct {
	uid    string
	task   protocol.Task
	result protocol.Result
	err    error
}

func (c *Controller) freeSlots(w *worker) int {
	// Both counters include the same managed work. The supervisor can also
	// report work left by the previous controller after a restart.
	return min(c.policy.Slots, w.status.Slots) - max(w.active, *w.status.Active)
}

func (c *Controller) dispatch(ctx context.Context, w *worker, counts *jobs.Counts) error {
	free := c.freeSlots(w)
	for free > 0 && counts.Queued > 0 && ctx.Err() == nil {
		instance := w.instance
		finish := func() {}
		if guard, ok := c.runtime.(runtime.DispatchGuard); ok {
			finish, ok = guard.BeginDispatch(instance)
			if !ok {
				break
			}
		}
		t, ok, err := c.store.Claim(instance.ID)
		if err != nil || !ok {
			finish()
			return err
		}
		counts.Queued--
		counts.Running++
		w.active++
		free--
		c.wg.Add(1)
		go func() {
			defer c.wg.Done()
			result, err := c.client.Work(w.ctx, instance, t)
			finish()
			select {
			case c.done <- completion{uid: instance.UID, task: t, result: result, err: err}:
			case <-ctx.Done():
			}
		}()
	}
	return nil
}

func (c *Controller) finish(event completion) error {
	if w := c.workers[event.uid]; w != nil {
		w.active--
	}
	if event.err == nil {
		return c.store.Finish(event.task, &event.result, "", false)
	}
	slog.Warn("attempt failed", "job", event.task.ID, "error", event.err)
	permanent := errors.Is(event.err, protocol.ErrRejected)
	reason := "worker unavailable or invalid response"
	if permanent {
		reason = event.err.Error()
	}
	return c.store.Finish(event.task, nil, reason, !permanent)
}
