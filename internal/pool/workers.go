package pool

import (
	"cmp"
	"context"
	"fmt"
	"slices"
	"time"

	"github.com/wals5/scaletozero/internal/protocol"
	"github.com/wals5/scaletozero/internal/runtime"
	"github.com/wals5/scaletozero/internal/scaling"
)

func (w *worker) ready() bool {
	return !w.draining && w.status.Phase == protocol.Ready && w.status.Active != nil
}

// An admission fence blocks dispatch and restoration. It does not erase
// evidence of continuous inactivity while a VM enters standby.
func (w *worker) accepting() bool {
	return w.ready() && !w.status.AdmissionBlocked
}

func (w *worker) fullSize() bool { return !w.instance.Standby && !w.instance.Reduced }

func (w *worker) busy() bool {
	return w.active > 0 || (w.status.Active != nil && *w.status.Active > 0)
}

func (w *worker) warm() bool { return w.accepting() && w.fullSize() && !w.busy() }

// Give a starting or unreachable worker a bounded time to recover. After that it
// still consumes a hard slot, but cannot satisfy demand on its own.
func (w *worker) unavailable(now time.Time, timeout time.Duration) bool {
	// Boot and template preparation own the guest until they finish.
	// Preserve their elapsed time when a slow start returns to the pool.
	if w.instance.Maintenance && w.launchedHere && w.firstReady.IsZero() {
		if w.unavailableSince.IsZero() {
			w.unavailableSince = now
		}
		return false
	}
	if w.ready() || w.instance.Maintenance || w.busy() || w.status.AdmissionBlocked {
		w.unavailableSince = time.Time{}
		return false
	}
	if w.unavailableSince.IsZero() {
		w.unavailableSince = now
	}
	return now.Sub(w.unavailableSince) >= timeout
}

func (c *Controller) reconcileCapacity(ctx context.Context, view *Snapshot, clock func() time.Time) bool {
	now := view.ObservedAt
	warm, busy := 0, 0
	for _, w := range c.workers {
		if w.ready() && w.firstReady.IsZero() {
			w.firstReady = now
		}
		if w.busy() {
			busy++
		} else if w.warm() {
			warm++
		}
		switch {
		case w.draining:
			view.Draining++
		case !w.fresh && !w.ready():
			// No new evidence yet. The probe has its own deadline.
		case w.unavailable(now, c.policy.StartupTimeout):
			// Retire stalled launches even after the last request disappears.
			// Unknown activity or a missing supervisor is never proof of idleness.
			stalled := w.status.Active != nil && (w.status.Phase == protocol.Starting || w.status.Phase == protocol.Failed)
			if stalled {
				if view.Queued > 0 || c.policy.WarmWorkers > 0 {
					c.launch.fail(clock(), fmt.Sprintf("worker %s remained unready for %s", w.instance.ID, c.policy.StartupTimeout))
				}
				w.draining = true
				view.Draining++
			} else {
				c.withdrawPending(ctx, w)
				view.Unavailable++
			}
		case w.ready() && w.instance.Standby:
			view.Standby++
		case w.ready():
			view.Ready++
		}
	}
	available := view.Workers - view.Draining - view.Unavailable
	// Busy workers can occupy more machines than the ideal packed target.
	// Do not disturb their claims or wait for an impossible reserve.
	reserve := min(c.policy.WarmWorkers, max(0, view.Target-busy))
	for _, w := range c.workers {
		if !w.fresh && !w.draining && !w.busy() && view.Queued == 0 {
			continue // Preserve the prior clock, but never drain on an old sample.
		}
		idle := w.ready() && !w.busy() && view.Queued == 0
		w.idleSince = scaling.IdleSince(w.idleSince, now, idle)
		if !idle {
			w.reclaimRequested = false
		}
		if c.policy.CanDrain(w.idleSince, now, available, view.Target) && (!w.warm() || warm > reserve) {
			// Fence locally before the first RPC. Even a lost acknowledgment
			// may mean the worker permanently closed its admission gate.
			if w.warm() {
				warm--
			}
			w.draining = true
			view.Draining++
			if w.instance.Standby {
				view.Standby--
			} else {
				view.Ready--
			}
			available--
		}
		if w.draining {
			c.stop(ctx, w)
		} else if !w.instance.Standby && !w.reclaimRequested && c.policy.CanReduce(w.idleSince, now) {
			// One attempt per idle period. Lack of headroom must never
			// cause repeated reclaim or delay the original drain deadline.
			w.reclaimRequested = true
			c.standby.SetStandby(w.ctx, w.instance, true)
		}
	}
	missingWarm := max(0, reserve-warm)
	if view.Queued > 0 || c.policy.WarmWorkers > 0 {
		if c.standby != nil && (view.Queued > 0 || missingWarm > 0) {
			c.restore(view.Queued, missingWarm)
		}
		missing := min(view.Target-available, c.policy.MaxWorkers-view.Workers)
		c.provision(ctx, view, missing, clock)
	}
	if c.launching && c.creating != "" {
		view.Starting++
	}
	c.capacityStatus(view, view.Queued > 0 || missingWarm > 0)
	return view.Queued > 0 || view.Draining > 0 || missingWarm > 0
}

// Restore as few workers as possible. Prefer standby on ties so an active
// request finishing does not displace a pending restore.
func (c *Controller) restore(queued, missingWarm int) {
	var candidates []*worker
	for _, w := range c.workers {
		if w.fresh && !w.fullSize() && w.accepting() && c.freeSlots(w) > 0 {
			candidates = append(candidates, w)
		}
	}
	slices.SortFunc(candidates, func(a, b *worker) int {
		if bySlots := cmp.Compare(c.freeSlots(b), c.freeSlots(a)); bySlots != 0 {
			return bySlots
		}
		if a.instance.Standby != b.instance.Standby {
			if a.instance.Standby {
				return -1
			}
			return 1
		}
		return cmp.Compare(a.instance.ID, b.instance.ID)
	})
	for _, w := range candidates {
		switch {
		case queued > 0:
			queued -= c.freeSlots(w)
		case missingWarm == 0:
			return
		case w.busy():
			continue
		default:
			missingWarm--
		}
		c.standby.SetStandby(w.ctx, w.instance, false)
	}
}

// observe reconciles against the runtime's complete inventory. Missing UIDs
// cancel outstanding requests. Never carry over a previously healthy sample.
func (c *Controller) observe(ctx context.Context, instances []runtime.Instance, now time.Time, repliesOnly bool) {
	current := make(map[string]*worker, len(instances))
	pending := 0
	for _, instance := range instances {
		launched := c.creating == instance.ID
		if launched {
			c.creating = ""
		}
		w := c.workers[instance.UID]
		if w == nil {
			w = &worker{launchedHere: launched}
			w.ctx, w.cancel = context.WithCancel(ctx)
		}
		current[instance.UID] = w
		changed := w.instance != instance
		if changed {
			w.resetProbe()
			w.status = protocol.Status{}
			w.unreachable = false
		}
		w.fresh = true
		w.instance = instance
		if instance.Exited && !instance.Deleting {
			c.unexpectedExit(w, now)
		}
		if instance.Exited || instance.Deleting {
			w.draining = true
			if instance.Exited {
				w.cancel()
			}
			continue
		}
		if instance.Retire {
			w.draining = true
		}
		// After a positive terminate acknowledgment only the runtime can
		// confirm exit. The guest may no longer answer management requests.
		if w.stopping || w.terminationAck || instance.URL == "" || instance.Maintenance {
			w.resetProbe()
			w.status = protocol.Status{}
			w.unreachable = false
			continue
		}
		w.fresh = false
		if w.probe == nil {
			if repliesOnly && !changed {
				continue
			}
			c.probeStatus(w)
		}
		if !w.probe.finished {
			pending++
		}
	}
	for uid, w := range c.workers {
		if current[uid] == nil {
			c.unexpectedExit(w, now)
			w.cancel()
		}
	}
	c.collectProbes(ctx, current, pending)
	c.workers = current
}
