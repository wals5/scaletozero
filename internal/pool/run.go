package pool

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/wals5/scaletozero/internal/protocol"
	"github.com/wals5/scaletozero/internal/runtime"
)

// Run serializes all queue transitions and inventory changes. A new submission
// or a free slot advances the next check. The first event sets the deadline
// so a steady stream of submissions cannot postpone dispatch.
func (c *Controller) Run(ctx context.Context) error {
	ctx, cancel := context.WithCancel(ctx)
	defer func() { cancel(); c.wg.Wait() }()
	next := time.Now()
	timer := time.NewTimer(0) // Recover durable work even without a notification.
	defer timer.Stop()
	var changes, demand <-chan struct{}
	if c.service != nil {
		demand = c.service.Changes()
		defer c.service.Close()
	} else {
		demand = c.store.Submitted()
	}
	if notifier, ok := c.runtime.(runtime.Notifier); ok {
		changes = notifier.Changes()
	}
	var pendingDelay, failureDelay time.Duration
	for {
		delay := 5 * time.Millisecond // Batch bursts into one inventory read.
		select {
		case <-ctx.Done():
			return nil
		case <-demand:
		case result := <-c.stopped:
			c.finishStop(result)
			// Leave failed drains on the normal retry timer.
			if !result.ack {
				continue
			}
		case _, open := <-changes:
			if !open {
				changes = nil
				continue
			}
		case result := <-c.done:
			if err := c.finish(result); err != nil {
				return fmt.Errorf("commit task: %w", err)
			}
			if result.err != nil && !errors.Is(result.err, protocol.ErrRejected) {
				failureDelay = backoff(failureDelay)
				delay = failureDelay
			} else {
				failureDelay = 0
			}
		case <-timer.C:
			start := time.Now()
			pending, err := c.step(ctx, time.Now)
			if err != nil {
				return err
			}
			if pending {
				pendingDelay = backoff(pendingDelay)
			} else {
				pendingDelay = 0
			}
			next = c.nextCheck(start, time.Now(), pendingDelay)
			timer.Reset(time.Until(next))
			continue
		}
		if earlier := time.Now().Add(delay); earlier.Before(next) {
			next = earlier
			timer.Reset(delay)
		}
	}
}

func backoff(previous time.Duration) time.Duration {
	return min(500*time.Millisecond, max(25*time.Millisecond, 2*previous))
}

// Pending launches, restores and drains have bounded retry delays. A stable
// pool sleeps until the normal interval or a known idle deadline. Never
// repeatedly arm a past deadline for a worker retained by the capacity floor.
func (c *Controller) nextCheck(start, now time.Time, pendingDelay time.Duration) time.Time {
	delay := c.interval
	if pendingDelay > 0 {
		if len(c.workers) == 0 && c.launch.retryAt.After(start) {
			// No readiness probes to perform during the launch cooldown.
			delay = min(delay, c.launch.retryAt.Sub(now))
		} else {
			delay = min(delay, pendingDelay)
		}
	}
	next := now.Add(delay)
	for _, w := range c.workers {
		if !w.draining && !w.unavailableSince.IsZero() {
			deadline := w.unavailableSince.Add(c.policy.StartupTimeout)
			if deadline.After(start) && deadline.Before(next) {
				next = deadline
			}
		}
		if w.idleSince.IsZero() || w.draining {
			continue
		}
		deadline := w.idleSince.Add(c.policy.IdleTimeout)
		if c.policy.StandbyAfter > 0 && !w.instance.Standby && !w.reclaimRequested {
			deadline = w.idleSince.Add(c.policy.StandbyAfter)
		}
		if deadline.After(start) && deadline.Before(next) {
			next = deadline
		}
	}
	return next
}
