package pool

import (
	"slices"
	"strings"
	"time"

	"github.com/wals5/scaletozero/internal/protocol"
)

// API diagnostics should fit on one line even when a runtime reports
// multiple failed placement attempts.
func summary(err error) string {
	text := strings.Join(strings.Fields(err.Error()), " ")
	const limit = 240
	if chars := []rune(text); len(chars) > limit {
		return string(chars[:limit-1]) + "…"
	}
	return text
}

func (c *Controller) publish(view Snapshot, now time.Time) {
	view.CheckedAt = now
	view.LastLaunchError = c.launch.message
	view.LastLaunchErrorAt = c.launch.failedAt
	view.NextLaunchAt = time.Time{}
	if view.BlockedReason == "launch_backoff" && now.Before(c.launch.retryAt) {
		view.NextLaunchAt = c.launch.retryAt
	}
	c.latest.Store(&view)
}

// Readiness alone does not imply a dispatchable slot. The additional
// counters describe overlapping conditions in the last good inventory.
func (c *Controller) capacityStatus(view *Snapshot, waiting bool) {
	restoring := false
	for _, w := range c.workers {
		if w.status.Phase != "" && w.status.Active == nil {
			view.UnknownActivity++
			view.UnknownWorkers = append(view.UnknownWorkers, w.instance.ID)
		}
		switch {
		case w.draining:
			continue
		case w.instance.Maintenance && w.launchedHere && w.firstReady.IsZero():
			// VM boot and snapshot preparation also hold a maintenance lock.
			view.Starting++
		case w.instance.Maintenance:
			view.Maintenance++
		case w.unreachable:
			view.Unreachable++
		case w.status.Phase == "" || w.status.Phase == protocol.Starting:
			view.Starting++
		}
		if w.instance.Reduced {
			view.Reduced++
		}
		if w.status.AdmissionBlocked {
			view.AdmissionBlocked++
		}
		if w.probe != nil || !w.accepting() {
			continue
		}
		if w.fullSize() {
			view.AvailableSlots += max(0, c.freeSlots(w))
		} else if c.freeSlots(w) > 0 {
			restoring = true
		}
	}
	slices.Sort(view.UnknownWorkers)
	c.zeroStatus(view)
	if !waiting {
		return
	}
	switch {
	case view.ObservedAt.Before(c.launch.retryAt) && view.Workers-view.Draining-view.Unavailable < view.Target:
		view.BlockedReason = "launch_backoff"
	case view.UnknownActivity > 0:
		view.BlockedReason = "activity_unknown"
	case view.Unreachable > 0:
		view.BlockedReason = "unreachable"
	case view.Unavailable > 0:
		view.BlockedReason = "unavailable"
	case view.AdmissionBlocked > 0:
		view.BlockedReason = "admission_blocked"
	case restoring:
		view.BlockedReason = "restoring"
	case view.Starting > 0:
		view.BlockedReason = "starting"
	case view.Maintenance > 0:
		view.BlockedReason = "maintenance"
	case view.Draining > 0:
		view.BlockedReason = "draining"
	default:
		view.BlockedReason = "no_free_slots"
	}
}

// Report why a pool cannot reach zero even without pending demand. A deadline
// is meaningful only if all retained workers have evidence of inactivity.
func (c *Controller) zeroStatus(v *Snapshot) {
	switch {
	case v.UnknownActivity > 0:
		v.ZeroBlockedReason = "activity_unknown"
	case c.policy.WarmWorkers > 0:
		v.ZeroBlockedReason = "warm_pool"
	case v.Running > 0:
		v.ZeroBlockedReason = "active"
	case v.Queued > 0:
		v.ZeroBlockedReason = "pending"
	case v.Unreachable > 0:
		v.ZeroBlockedReason = "unreachable"
	case v.Unavailable > 0:
		v.ZeroBlockedReason = "unavailable"
	case v.Starting > 0:
		v.ZeroBlockedReason = "starting"
	case v.Maintenance > 0:
		v.ZeroBlockedReason = "maintenance"
	case v.Draining > 0:
		v.ZeroBlockedReason = "draining"
	case v.Workers > 0:
		var last time.Time
		for _, w := range c.workers {
			if w.idleSince.IsZero() {
				v.ZeroBlockedReason = "active"
				return
			}
			if w.idleSince.After(last) {
				last = w.idleSince
			}
		}
		v.ZeroBlockedReason = "idle_timeout"
		v.IdleDeadline = last.Add(c.policy.IdleTimeout)
	}
}
