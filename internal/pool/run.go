package pool

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/wals5/scaletozero/internal/protocol"
	"github.com/wals5/scaletozero/internal/runtime"
)

const batchWindow = 5 * time.Millisecond

type inventoryResult struct {
	items []runtime.Instance
	err   error
}

// Run serializes all queue transitions and inventory changes. A new submission
// or a free slot advances the next check. The first event sets the deadline
// so a steady stream of submissions cannot postpone dispatch.
func (c *Controller) Run(ctx context.Context) error {
	ctx, cancel := context.WithCancel(ctx)
	defer func() { cancel(); c.wg.Wait() }()
	next := time.Now()
	timer := time.NewTimer(0) // Recover durable work even without a notification.
	defer timer.Stop()
	demand := c.source.changes()
	defer c.source.close()
	var changes <-chan struct{}
	if notifier, ok := c.runtime.(runtime.Notifier); ok {
		changes = notifier.Changes()
	}
	var pendingDelay, failureDelay time.Duration
	listed := make(chan inventoryResult, 1)
	var listing, stale, changed, repliesOnly bool
	var start time.Time
	read := func(late bool) {
		start = time.Now()
		listing, repliesOnly = true, late
		c.wg.Add(1)
		go func() {
			defer c.wg.Done()
			items, err := c.runtime.List(ctx)
			listed <- inventoryResult{items, err}
		}()
	}
	for {
		delay := batchWindow // Batch bursts into one inventory read.
		select {
		case <-ctx.Done():
			return nil
		case <-demand:
		case p := <-c.probed:
			if w := c.workers[p.uid]; w == nil || w.probe != p {
				continue
			}
			p.finished = true
			// Revalidate late replies without starting a fresh wave of
			// probes. Leave the regular poll and its idle deadlines armed.
			if !listing {
				read(true)
			}
			continue
		case result := <-c.created:
			c.finishCreate(ctx, result, time.Now())
			// A read begun before the reply cannot settle this launch.
			stale = listing
			delay = 0
		case result := <-c.stopped:
			c.finishStop(result, time.Now())
			// Leave failed drains on the normal retry timer.
			if !result.ack {
				continue
			}
		case _, open := <-changes:
			changed = changed || listing && open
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
			if listing {
				changed = true
				continue
			}
			read(false)
			continue
		case result := <-listed:
			listing = false
			if stale {
				stale, changed = false, false
				next = time.Now()
				timer.Reset(0)
				continue
			}
			pending, err := c.applyList(ctx, result.items, result.err, time.Now, repliesOnly)
			if err != nil {
				return err
			}
			if pending && !repliesOnly {
				pendingDelay = backoff(pendingDelay)
			} else if !pending {
				pendingDelay = 0
			}
			deadline := c.nextCheck(start, time.Now(), pendingDelay)
			if !repliesOnly || deadline.Before(next) {
				next = deadline
			}
			if changed {
				changed = false
				next = time.Now()
			}
			timer.Reset(time.Until(next))
			continue
		}
		if listing && repliesOnly {
			changed = true
		}
		if earlier := time.Now().Add(delay); !listing && earlier.Before(next) {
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
