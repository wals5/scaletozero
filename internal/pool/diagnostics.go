package pool

import (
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
		if !w.accepting() {
			continue
		}
		if w.fullSize() {
			view.AvailableSlots += max(0, c.freeSlots(w))
		} else if c.freeSlots(w) > 0 {
			restoring = true
		}
	}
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
