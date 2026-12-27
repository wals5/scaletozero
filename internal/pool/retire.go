package pool

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/wals5/scaletozero/internal/protocol"
	"github.com/wals5/scaletozero/internal/runtime"
)

type stopResult struct {
	uid       string
	pendingID string
	ack       bool
}

// All retirement I/O shares a bound and a per-UID fence. Only the runtime
// can prove that a pending launch has never received work. Keep it out of
// dispatch until the proof returns, including across controller restarts.
func (c *Controller) retire(ctx context.Context, w *worker, operation func() error) {
	w.stopping = true
	result := stopResult{uid: w.instance.UID}
	if !w.draining {
		result.pendingID = w.instance.ID
	}
	c.retiring++
	c.wg.Add(1)
	go func() {
		defer c.wg.Done()
		err := operation()
		if err != nil && ctx.Err() == nil {
			slog.Warn("worker retirement not confirmed", "uid", result.uid, "error", err)
		}
		result.ack = err == nil
		select {
		case c.stopped <- result:
		case <-ctx.Done():
		}
	}()
}

func (c *Controller) stop(ctx context.Context, w *worker) {
	i := w.instance
	if w.stopping || c.retiring >= 16 || i.Deleting {
		return
	}
	if i.Exited {
		c.retire(ctx, w, func() error { return c.runtime.Delete(ctx, i) })
		return
	}
	if w.terminationAck || w.active != 0 || w.status.Phase == "" || w.status.Phase == protocol.Terminating {
		return
	}
	c.retire(ctx, w, func() error {
		if err := c.client.Drain(ctx, i); err != nil {
			return err
		}
		return c.client.Terminate(ctx, i)
	})
}

func (c *Controller) withdrawPending(ctx context.Context, w *worker) {
	canceler, ok := c.runtime.(runtime.PendingCanceler)
	if !ok || w.stopping || c.retiring >= 16 || !w.firstReady.IsZero() || w.status.Phase != "" || w.busy() {
		return
	}
	i := w.instance
	c.retire(ctx, w, func() error { return canceler.CancelPending(ctx, i) })
}

func (c *Controller) finishStop(result stopResult, now time.Time) {
	c.retiring--
	if result.ack && result.pendingID != "" {
		counts, err := c.source.counts(nil)
		if err != nil || counts.Queued > 0 || c.policy.WarmWorkers > 0 {
			c.launch.fail(now, fmt.Sprintf("worker %s remained pending for %s", result.pendingID, c.policy.StartupTimeout))
		}
	}
	if w := c.workers[result.uid]; w != nil {
		w.stopping = false
		if result.ack {
			w.terminationAck = true
			w.draining = true
			w.resetProbe()
		}
	}
}
