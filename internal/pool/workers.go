package pool

import (
	"cmp"
	"context"
	"fmt"
	"log/slog"
	"slices"
	"sync"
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

// Give a starting or unreachable worker a minute to recover. After that it
// still consumes a hard slot, but cannot satisfy demand on its own.
func (w *worker) unavailable(now time.Time) bool {
	if w.ready() || w.instance.Maintenance || w.busy() || w.status.AdmissionBlocked {
		w.unavailableSince = time.Time{}
		return false
	}
	if w.unavailableSince.IsZero() {
		w.unavailableSince = now
	}
	return now.Sub(w.unavailableSince) >= time.Minute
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
		case w.unavailable(now):
			// At the hard limit an engine stuck in startup can block the
			// entire queue. Only a responsive, known idle supervisor may be
			// retired, and only through the normal two-phase drain.
			if view.Workers >= c.policy.MaxWorkers && (view.Queued > 0 || c.policy.WarmWorkers > 0) &&
				w.status.Active != nil && (w.status.Phase == protocol.Starting || w.status.Phase == protocol.Failed) {
				c.launch.fail(clock(), fmt.Sprintf("worker %s remained unready for one minute", w.instance.ID))
				w.draining = true
				view.Draining++
			} else {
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
	c.capacityStatus(view, view.Queued > 0 || missingWarm > 0)
	return view.Queued > 0 || view.Draining > 0 || missingWarm > 0
}

// Restore as few workers as possible. Prefer standby on ties so an active
// request finishing does not displace a pending restore.
func (c *Controller) restore(queued, missingWarm int) {
	var candidates []*worker
	for _, w := range c.workers {
		if !w.fullSize() && w.accepting() && c.freeSlots(w) > 0 {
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

func (c *Controller) stop(ctx context.Context, w *worker) {
	if w.terminationAck || w.active != 0 || w.instance.Deleting || w.instance.Exited || w.status.Phase == "" || w.status.Phase == protocol.Terminating {
		return
	}
	// A hook can recover unknown activity. Termination requires an explicit
	// positive drain acknowledgment and another atomic check by compute_ctl.
	if err := c.client.Drain(ctx, w.instance); err != nil {
		return
	}
	if err := c.client.Terminate(ctx, w.instance); err != nil {
		slog.Warn("termination not confirmed", "worker", w.instance.ID, "error", err)
		return
	}
	w.terminationAck = true
}

// observe reconciles against the runtime's complete inventory. Missing UIDs
// cancel outstanding requests. Never carry over a previously healthy sample.
func (c *Controller) observe(ctx context.Context, instances []runtime.Instance, now time.Time) {
	current := make(map[string]*worker, len(instances))
	var probes sync.WaitGroup
	for _, instance := range instances {
		if c.creating == instance.ID {
			c.creating = ""
		}
		w := c.workers[instance.UID]
		if w == nil {
			w = &worker{}
			w.ctx, w.cancel = context.WithCancel(ctx)
		}
		current[instance.UID] = w
		w.instance, w.status = instance, protocol.Status{}
		if instance.Exited && !instance.Deleting {
			c.unexpectedExit(w, now)
			// Keep counting this UID until List confirms removal.
			if err := c.runtime.Delete(ctx, instance); err != nil {
				slog.Warn("cleanup failed", "worker", instance.ID, "error", err)
			}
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
		if w.terminationAck || instance.URL == "" || instance.Maintenance {
			w.unreachable = false
			continue
		}
		probes.Add(1)
		go func() {
			defer probes.Done()
			s, err := c.client.Status(ctx, instance)
			if err != nil {
				if !w.unreachable {
					slog.Warn("status unavailable", "worker", instance.ID, "error", err)
				}
				w.unreachable = true
				return
			}
			w.unreachable = false
			w.status = s
			if s.Phase == protocol.Draining || s.Phase == protocol.Terminating {
				w.draining = true
			}
		}()
	}
	for uid, w := range c.workers {
		if current[uid] == nil {
			c.unexpectedExit(w, now)
			w.cancel()
		}
	}
	probes.Wait()
	c.workers = current
}
