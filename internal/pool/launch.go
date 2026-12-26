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
	if w.draining || (!w.firstReady.IsZero() && now.Sub(w.firstReady) >= 10*time.Second) {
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

// Retries use the same name until either Create or List observes that ID.
func (c *Controller) provision(ctx context.Context, view *Snapshot, missing int, clock func() time.Time) {
	if clock().Before(c.launch.retryAt) {
		return
	}
	for missing > 0 && ctx.Err() == nil {
		if c.service != nil {
			// A slow Create can outlive the whole burst. Do not start the
			// rest of the batch once the waiting clients have gone.
			view.Queued, _ = c.service.Counts()
			view.Target = c.policy.Target(view.Queued, view.Running)
			if view.Target <= view.Workers-view.Draining-view.Unavailable {
				break
			}
		}
		if c.creating == "" {
			c.creating = "stz-" + protocol.NewID()
		}
		// Do not report a stale zero inventory during slow placement.
		if view.Workers == 0 {
			pending := *view
			pending.Starting++
			pending.ZeroBlockedReason = "starting"
			c.publish(pending, clock())
		}
		instance, err := c.runtime.Create(ctx, c.creating)
		if err != nil {
			if ctx.Err() == nil {
				// A slow failed Create must not consume its own backoff.
				c.launch.fail(clock(), summary(err))
			}
			break
		}
		c.creating = ""
		// Track even a launch that disappears before the first List.
		w := &worker{instance: instance, launchedHere: true}
		w.ctx, w.cancel = context.WithCancel(ctx)
		c.workers[instance.UID] = w
		view.Workers++
		missing--
		if instance.Exited {
			c.unexpectedExit(w, clock())
			w.draining = true
			view.Draining++
			break
		}
	}
}
