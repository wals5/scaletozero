package pool

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/wals5/scaletozero/internal/protocol"
	"github.com/wals5/scaletozero/internal/runtime"
)

// Gate only new launches. Queue events, healthy worker dispatch, and cleanup
// must still run while the runtime or engine is failing to start workers.
type launchBackoff struct {
	delay             time.Duration
	failedAt, retryAt time.Time
	message           string
}

func (b *launchBackoff) fail(now time.Time, message string) {
	if now.Before(b.retryAt) {
		return // A batch of simultaneous exits is one failure.
	}
	if now.Sub(b.failedAt) >= time.Minute {
		b.delay = 0
	}
	b.delay = min(30*time.Second, max(500*time.Millisecond, b.delay*2))
	b.failedAt, b.retryAt, b.message = now, now.Add(b.delay), message
	slog.Warn("worker launch failed", "error", message, "retry_at", b.retryAt)
}

// Even a worker that briefly reported ready can be in a startup crash loop.
// Only the first unexpected exit for a UID contributes to the backoff.
func (c *Controller) unexpectedExit(w *worker, now time.Time) {
	if w.draining || w.stopping || (!w.firstReady.IsZero() && now.Sub(w.firstReady) >= 10*time.Second) {
		return
	}
	message := fmt.Sprintf("worker %s exited before becoming ready", w.instance.ID)
	if !w.firstReady.IsZero() {
		message = fmt.Sprintf("worker %s exited shortly after becoming ready", w.instance.ID)
	}
	if reporter, ok := c.runtime.(interface{ ExitError(runtime.Instance) error }); ok {
		if err := reporter.ExitError(w.instance); err != nil {
			message += ": " + summary(err)
		}
	}
	c.launch.fail(now, message)
}

type createResult struct {
	instance runtime.Instance
	err      error
}

// At most one Create runs at a time. Re-evaluate demand before the next
// launch so a canceled burst cannot fill the pool.
func (c *Controller) provision(ctx context.Context, view *Snapshot, missing int, clock func() time.Time) {
	if missing <= 0 || c.launching || clock().Before(c.launch.retryAt) || ctx.Err() != nil {
		return
	}
	if c.creating == "" {
		c.creating = "stz-" + protocol.NewID()
	}
	id := c.creating
	c.launching = true
	if view.Workers == 0 {
		pending := *view
		pending.Starting++
		pending.ZeroBlockedReason = "starting"
		c.publish(pending, clock())
	}
	c.wg.Add(1)
	go func() {
		defer c.wg.Done()
		i, err := c.runtime.Create(ctx, id)
		select {
		case c.created <- createResult{i, err}:
		case <-ctx.Done():
		}
	}()
}

func (c *Controller) finishCreate(ctx context.Context, result createResult, now time.Time) {
	c.launching = false
	if c.creating == "" {
		return // List has already discovered this worker, possibly even its exit.
	}
	if result.err != nil {
		// Retain the name for retries. Only a subsequent successful List
		// can confirm absence after a lost response.
		c.launch.fail(now, summary(result.err))
		view := c.Snapshot()
		if view.Workers < view.Target {
			view.BlockedReason = "launch_backoff"
		}
		c.publish(view, now)
		return
	}
	c.creating = ""
	i := result.instance
	w := &worker{instance: i, launchedHere: true, fresh: true, unavailableSince: now}
	w.ctx, w.cancel = context.WithCancel(ctx)
	c.workers[i.UID] = w
	if i.Exited {
		c.unexpectedExit(w, now)
		w.draining = true
	}
}
