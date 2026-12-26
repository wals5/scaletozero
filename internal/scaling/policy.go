// Package scaling contains pure decisions. The pool performs all I/O.
package scaling

import (
	"errors"
	"time"
)

type Policy struct {
	MaxWorkers     int
	Slots          int
	IdleTimeout    time.Duration
	StartupTimeout time.Duration
	StandbyAfter   time.Duration
	WarmWorkers    int
}

func (p Policy) Validate() error {
	if p.MaxWorkers < 1 || p.MaxWorkers > 1000 || p.Slots < 1 || p.Slots > 1024 || p.IdleTimeout <= 0 {
		return errors.New("need 1..1000 workers, 1..1024 slots and a positive idle timeout")
	}
	if p.StartupTimeout < 0 {
		return errors.New("startup timeout must not be negative")
	}
	if p.StandbyAfter < 0 || p.StandbyAfter >= p.IdleTimeout {
		return errors.New("standby interval must be zero or shorter than the idle timeout")
	}
	if p.WarmWorkers < 0 || p.WarmWorkers > p.MaxWorkers {
		return errors.New("warm worker count must be between zero and max workers")
	}
	if p.WarmWorkers > 0 && p.StandbyAfter > 0 {
		return errors.New("warm workers and standby are mutually exclusive")
	}
	return nil
}

// Target is a capacity goal. Reaching it must never interrupt active work.
func (p Policy) Target(queued, running int) int {
	return min(p.MaxWorkers, (queued+running+p.Slots-1)/p.Slots+p.WarmWorkers)
}

// IdleSince resets the idle interval whenever evidence is lost.
func IdleSince(previous, now time.Time, confirmedIdle bool) time.Time {
	if !confirmedIdle {
		return time.Time{}
	}
	if previous.IsZero() {
		return now
	}
	return previous
}

func (p Policy) CanDrain(since, now time.Time, current, target int) bool {
	return current > target && !since.IsZero() && now.Sub(since) >= p.IdleTimeout
}

// CanReduce uses the same continuous idle evidence as scale-in. A late
// reconciliation should proceed directly to drain when the deadline passed.
func (p Policy) CanReduce(since, now time.Time) bool {
	idle := now.Sub(since)
	return p.StandbyAfter > 0 && !since.IsZero() && idle >= p.StandbyAfter && idle < p.IdleTimeout
}
