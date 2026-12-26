package pool

import (
	"context"
	"errors"
	"log/slog"
	"net/url"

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
				// A concurrent operation invalidated this observation.
				w.status.AdmissionBlocked = true
				break
			}
		}
		if c.service != nil {
			if !c.service.Assign(instance.UID, instance.ID, instance.URL, finish) {
				finish()
				counts.Queued = 0
				return nil
			}
			counts.Queued--
			counts.Running++
			w.active++
			free--
			continue
		}
		t, ok, err := c.store.Claim(instance.ID)
		if err != nil || !ok {
			finish()
			if err == nil {
				// Cancellation can remove the final job between Counts and Claim.
				counts.Queued = 0
			}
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
	return c.store.Finish(event.task, nil, failureReason(event.err), !permanent)
}

func failureReason(err error) string {
	var transport *url.Error
	switch {
	case errors.Is(err, context.DeadlineExceeded):
		return "worker request timed out before a result was confirmed"
	case errors.Is(err, context.Canceled):
		return "worker disappeared before a result was confirmed"
	case errors.As(err, &transport):
		return "worker request failed: " + summary(transport.Err)
	default:
		return summary(err)
	}
}
