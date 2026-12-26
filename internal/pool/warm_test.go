package pool

import (
	"testing"
	"time"

	"github.com/wals5/scaletozero/internal/jobs"
)

func TestRunPrewarmsBeforeAnySubmission(t *testing.T) {
	f := setup(t, 1, 1)
	f.policy.WarmWorkers = 1
	f.runtime = &delayedInventory{inventory: f.rt}
	f.runLongInterval()
	f.await(func() bool { return f.Snapshot().Ready == 1 })
	if s := f.Snapshot(); s.Target != 1 || s.Workers != 1 || s.Counts != (jobs.Counts{}) {
		t.Fatal("prewarming did not converge", s)
	}
}

func TestWarmReserveRefillsThenDrainsOnlySurplus(t *testing.T) {
	f, r := withStandby(t, 2, 0)
	f.policy.WarmWorkers = 1
	f.tick(0)
	f.tick(1)
	if s := f.Snapshot(); s.Target != 1 || s.Workers != 1 || s.Ready != 1 {
		t.Fatal("empty startup did not create the reserve", s)
	}
	first := r.items[0]
	f.enqueue("one")
	f.tick(2)
	if s := f.Snapshot(); f.job("one").Worker != first.ID || s.Target != 2 || s.Workers != 2 {
		t.Fatal("missing replacement for used warm capacity", s)
	}
	f.enqueue("two")
	f.tick(3)
	if f.job("two").Worker != first.ID {
		t.Fatal("left an open slot while consuming the last warm worker")
	}
	r.items[0].Reduced = true
	f.enqueue("three")
	f.tick(4)
	if j := f.job("three"); j.Worker != r.items[1].ID || j.Attempts != 1 || len(r.created) != 2 || len(r.restored) != 0 {
		t.Fatal("did not use the remaining warm worker within the cap", j, r.created, r.restored)
	}
	for range 3 {
		f.ctl.release <- nil
		f.commit()
	}
	f.tick(5)
	f.tick(64)
	if f.ctl.drains != 0 || len(r.restored) != 0 {
		t.Fatal("premature drain or needless restore")
	}
	f.tick(65)
	if f.ctl.stops != 1 || !f.workers[first.UID].draining {
		t.Fatal("did not retire the reduced surplus", f.Snapshot())
	}
	r.items = r.items[1:]
	f.tick(130)
	if s := f.Snapshot(); s.Target != 1 || s.Workers != 1 || s.Ready != 1 || f.ctl.stops != 1 {
		t.Fatal("lost the reserve", s)
	}
}

func TestWarmWorkerRestoresAfterLastClaimAndReplacesLostUID(t *testing.T) {
	f, r := withStandby(t, 1, 0)
	f.policy.WarmWorkers = 1
	f.tick(0)
	f.enqueue("task")
	f.tick(1)
	r.items[0].Reduced = true
	f.tick(90)
	if len(r.restored) != 0 || f.job("task").State != jobs.Running {
		t.Fatal("warm reserve interrupted a running job")
	}
	f.ctl.release <- nil
	f.commit()
	f.tick(91)
	if len(r.restored) != 1 || r.restored[0] != r.items[0].ID {
		t.Fatal("retained worker did not restore to full size", r.restored)
	}
	r.items[0].Reduced = false
	f.tick(152)
	if f.ctl.drains != 0 {
		t.Fatal("idle timeout removed the reserve")
	}
	now := time.Unix(152, 0)
	if next := f.nextCheck(now, now, 0); !next.Equal(now.Add(f.interval)) {
		t.Fatal("rearmed an expired idle deadline", next)
	}
	r.items[0].Exited = true
	f.tick(153)
	if len(r.created) != 1 {
		t.Fatal("reused a hard slot before the old UID disappeared")
	}
	r.items = nil
	f.tick(154)
	if len(r.created) != 2 || r.created[0] == r.created[1] {
		t.Fatal("failed to replace a lost warm worker", r.created)
	}
}
