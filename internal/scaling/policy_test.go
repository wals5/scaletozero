package scaling

import (
	"testing"
	"time"
)

func TestTarget(t *testing.T) {
	p := Policy{MaxWorkers: 5, Slots: 2, IdleTimeout: time.Second}
	if err := p.Validate(); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct{ queued, running, want int }{
		{0, 0, 0}, {1, 0, 1}, {0, 2, 1}, {1, 2, 2}, {7, 3, 5}, {3000, 0, 5},
	} {
		if got := p.Target(tc.queued, tc.running); got != tc.want {
			t.Errorf("%+v: %d", tc, got)
		}
	}
	for _, bad := range []Policy{
		{},
		{MaxWorkers: 1001, Slots: 1, IdleTimeout: time.Second},
		{MaxWorkers: 1, IdleTimeout: time.Second},
		{MaxWorkers: 1, Slots: 1025, IdleTimeout: time.Second},
		{MaxWorkers: 1, Slots: 1, IdleTimeout: -1},
	} {
		if bad.Validate() == nil {
			t.Fatal(bad)
		}
	}
}

func TestUninterruptedIdle(t *testing.T) {
	p := Policy{MaxWorkers: 2, Slots: 1, IdleTimeout: time.Minute}
	start := time.Unix(100, 0)
	later := start.Add(time.Minute)
	s := IdleSince(time.Time{}, start, true)
	if p.CanDrain(s, later.Add(-1), 1, 0) || p.CanDrain(s, later, 1, 1) || !p.CanDrain(IdleSince(s, later, true), later, 1, 0) {
		t.Fatal("boundary")
	}
	s = IdleSince(s, later, false)
	if !s.IsZero() || p.CanDrain(s, later, 1, 0) || p.CanDrain(IdleSince(s, later, true), later, 1, 0) {
		t.Fatal("stale idle interval")
	}
}

func TestStandbyWindow(t *testing.T) {
	p := Policy{MaxWorkers: 1, Slots: 1, IdleTimeout: time.Minute}
	start := time.Unix(7, 0)
	if p.CanReduce(start, start.Add(time.Second)) {
		t.Fatal("enabled by default")
	}
	for _, v := range []time.Duration{-1, time.Minute, time.Hour} {
		p.StandbyAfter = v
		if p.Validate() == nil {
			t.Fatal("invalid interval", v)
		}
	}
	p.StandbyAfter = 10 * time.Second
	if p.Validate() != nil || p.CanReduce(start, start.Add(10*time.Second-1)) || !p.CanReduce(start, start.Add(10*time.Second)) || p.CanReduce(start, start.Add(time.Minute)) || p.CanReduce(time.Time{}, start) {
		t.Fatal("wrong standby window")
	}
}

func TestWarmCapacity(t *testing.T) {
	p := Policy{MaxWorkers: 4, Slots: 2, WarmWorkers: 2, IdleTimeout: time.Minute}
	if err := p.Validate(); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct{ queued, running, want int }{
		{0, 0, 2}, {0, 1, 3}, {1, 1, 3}, {1, 2, 4}, {100, 1, 4},
	} {
		if got := p.Target(tc.queued, tc.running); got != tc.want {
			t.Errorf("%+v: %d", tc, got)
		}
	}
	for _, n := range []int{-1, p.MaxWorkers + 1} {
		p.WarmWorkers = n
		if p.Validate() == nil {
			t.Fatalf("allowed %d warm workers", n)
		}
	}
	p.WarmWorkers = p.MaxWorkers
	if err := p.Validate(); err != nil {
		t.Fatal(err)
	}
	p.StandbyAfter = time.Second
	if p.Validate() == nil {
		t.Fatal("allowed warm workers with automatic standby")
	}
}
