package pool

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/wals5/scaletozero/internal/jobs"
	"github.com/wals5/scaletozero/internal/protocol"
	"github.com/wals5/scaletozero/internal/runtime"
)

func TestInventoryFailurePublishesFreshQueueOnly(t *testing.T) {
	f := setup(t, 1, 2)
	f.rt.Create(f.ctx, "one")
	f.tick(1)
	before := f.Snapshot()
	if before.AvailableSlots != 2 {
		t.Fatal(before)
	}
	f.rt.listErr = errors.New("inventory\nnot available")
	f.enqueue("job")
	f.tick(2)
	view := f.Snapshot()
	if view.Queued != 1 || view.Target != 1 || view.AvailableSlots != 0 || view.Workers != 1 ||
		view.BlockedReason != "inventory_unavailable" || view.InventoryError != "inventory not available" ||
		view.ObservedAt != before.ObservedAt || view.CheckedAt != time.Unix(2, 0) {
		t.Fatal(view)
	}
	f.rt.listErr = nil
	f.tick(3)
	if s := f.Snapshot(); s.Running != 1 || s.AvailableSlots != 1 || s.InventoryError != "" || s.BlockedReason != "" || s.ObservedAt != s.CheckedAt {
		t.Fatal(s)
	}
}

func TestBlockedCapacity(t *testing.T) {
	f, r := withStandby(t, 1, 0)
	r.Create(f.ctx, "one")
	w := &r.items[0]
	f.enqueue("waiting")
	check := func(at int, why string) Snapshot {
		t.Helper()
		f.tick(at)
		s := f.Snapshot()
		if s.BlockedReason != why || s.AvailableSlots != 0 || s.Queued != 1 || f.ctl.drains != 0 {
			t.Fatalf("want %q, got %+v", why, s)
		}
		return s
	}
	w.Maintenance = true
	if check(1, "maintenance").Maintenance != 1 {
		t.Fatal("missing maintenance")
	}
	w.Maintenance = false
	f.ctl.status.AdmissionBlocked = true
	if check(2, "admission_blocked").AdmissionBlocked != 1 {
		t.Fatal("missing admission hold")
	}
	f.ctl.status.AdmissionBlocked = false
	w.Reduced = true
	if check(3, "restoring").Reduced != 1 {
		t.Fatal("missing reduced worker")
	}
	w.Reduced = false
	*f.ctl.status.Active = 2
	check(4, "no_free_slots")
	f.ctl.status.Active = nil
	if check(5, "activity_unknown").UnknownActivity != 1 {
		t.Fatal("missing activity information")
	}
	check(70, "activity_unknown")
	f.ctl.statusErr = errors.New("offline")
	if check(140, "unreachable").Unreachable != 1 {
		t.Fatal("missing unreachable worker")
	}
	w.URL = ""
	check(210, "unavailable")
	if len(r.deleted) != 0 || len(r.created) != 1 || f.job("waiting").Attempts != 0 {
		t.Fatal("unsafe recovery without confirmed idle activity")
	}
}

func TestLaunchBackoffSurvivesSubmissionsAndRecovers(t *testing.T) {
	f := setup(t, 1, 2)
	f.rt.createErr = errors.New("placement refused")
	f.enqueue("one")
	now := time.Unix(100, 0)
	for i, ms := range []time.Duration{500, 1000, 2000, 4000, 8000, 16000, 30000, 30000} {
		f.at(now)
		s := f.Snapshot()
		if s.LastLaunchError != "placement refused" || s.BlockedReason != "launch_backoff" ||
			s.LastLaunchErrorAt != now || s.NextLaunchAt.Sub(now) != ms*time.Millisecond {
			t.Fatal(s)
		}
		if i == 0 {
			f.enqueue("two")
		}
		now = s.NextLaunchAt
		f.at(now.Add(-time.Nanosecond))
		if len(f.rt.created) != i+1 || f.rt.created[i] != f.rt.created[0] {
			t.Fatal("retried early or changed an ambiguous worker ID", f.rt.created)
		}
	}
	f.rt.createErr = nil
	f.at(now)
	if s := f.Snapshot(); s.Starting != 1 || s.BlockedReason != "starting" || !s.NextLaunchAt.IsZero() {
		t.Fatal(s)
	}
	f.at(now.Add(time.Second))
	if s := f.Snapshot(); s.Running != 2 || s.BlockedReason != "" || s.AvailableSlots != 0 {
		t.Fatal("failed to recover", s)
	}
}

func TestRapidExitsBackOffAcrossWorkerIDs(t *testing.T) {
	f := setup(t, 1, 1)
	f.enqueue("first")
	f.tick(0)
	f.rt.items = nil // Lost even before the first probe.
	f.tick(1)
	if s := f.Snapshot(); !strings.Contains(s.LastLaunchError, "before becoming ready") || s.NextLaunchAt.Sub(s.CheckedAt) != 500*time.Millisecond {
		t.Fatal(s)
	}
	f.tick(2)
	f.tick(3)
	f.rt.items[0].Exited = true
	f.tick(4)
	f.commit()
	f.at(time.Unix(4, 1)) // The failed attempt is now back in the queue.
	s := f.Snapshot()
	if !strings.Contains(s.LastLaunchError, "shortly after") || s.NextLaunchAt != time.Unix(5, 0) {
		t.Fatal(s)
	}
	f.tick(5) // Still the same terminal UID.
	f.rt.items = nil
	f.tick(6)
	f.tick(7)
	if len(f.rt.created) != 3 || f.job("first").Attempts != 2 || f.Snapshot().LastLaunchErrorAt != s.LastLaunchErrorAt {
		t.Fatal("recounted a terminal worker or failed to recover", f.Snapshot())
	}
}

func TestLaunchGateDoesNotBlockExistingCapacity(t *testing.T) {
	f := setup(t, 2, 1)
	f.rt.Create(f.ctx, "healthy")
	f.rt.createErr = errors.New("no placement")
	f.enqueue("first")
	f.enqueue("second")
	f.tick(0)
	if s := f.Snapshot(); s.Running != 1 || s.BlockedReason != "launch_backoff" {
		t.Fatal(s)
	}
	f.ctl.release <- nil
	f.commit()
	f.at(time.Unix(0, 1))
	if s := f.Snapshot(); s.Running != 1 || s.Queued != 0 || s.BlockedReason != "" || !s.NextLaunchAt.IsZero() {
		t.Fatal("available slot remained blocked", s)
	}
}

type bootInventory struct {
	*inventory
	exit bool
}

func (r *bootInventory) Create(ctx context.Context, id string) (runtime.Instance, error) {
	i, err := r.inventory.Create(ctx, id)
	i.Maintenance, i.Exited = !r.exit, r.exit
	r.items[len(r.items)-1] = i
	return i, err
}

func TestImmediateExitThenVMPreparation(t *testing.T) {
	f := setup(t, 1, 1)
	r := &bootInventory{inventory: f.rt, exit: true}
	f.runtime = r
	f.enqueue("first")
	f.tick(0)
	if s := f.Snapshot(); s.BlockedReason != "launch_backoff" || s.Draining != 1 || s.Starting != 0 {
		t.Fatal(s)
	}
	f.tick(1)
	r.items, r.exit = nil, false
	f.tick(2)
	if s := f.Snapshot(); s.BlockedReason != "starting" || s.Starting != 1 || s.Maintenance != 0 {
		t.Fatal("boot appeared as unrelated maintenance", s)
	}
}

func TestBootHandoffPreservesStartupBudget(t *testing.T) {
	f := setup(t, 1, 1)
	f.runtime = &bootInventory{inventory: f.rt}
	f.ctl.status.Phase = protocol.Starting
	f.enqueue("waiting")
	f.tick(0)
	f.tick(1)
	f.tick(15)
	f.rt.items[0].Maintenance = false
	f.tick(16)
	f.tick(59)
	if f.ctl.drains != 0 || f.Snapshot().Starting != 1 {
		t.Fatal("retired a guest before the readiness deadline", f.Snapshot())
	}
	f.tick(60) // Exactly one startup timeout after Create.
	if f.ctl.drains != 1 || f.ctl.stops != 1 {
		t.Fatal("handoff granted another startup timeout", f.Snapshot())
	}
}

func TestStuckKnownIdleStartupReleasesFullPoolThroughDrain(t *testing.T) {
	f := setup(t, 1, 1)
	f.rt.Create(f.ctx, "stuck")
	f.ctl.status.Phase = protocol.Starting
	f.enqueue("waiting")
	f.tick(0)
	f.tick(59)
	if f.ctl.drains != 0 || f.Snapshot().Starting != 1 {
		t.Fatal(f.Snapshot())
	}
	f.tick(60)
	if f.ctl.drains != 1 || f.ctl.stops != 1 || len(f.rt.deleted) != 0 || len(f.rt.created) != 1 {
		t.Fatal("expected normal drain before replacement")
	}
	f.rt.items[0].Exited = true
	f.tick(61)
	f.rt.items = nil
	f.ctl.status.Phase = protocol.Ready
	f.tick(62)
	f.tick(63)
	if j := f.job("waiting"); j.State != jobs.Running || j.Worker == "stuck" || j.Attempts != 1 {
		t.Fatal(j)
	}
}

func TestFailureReasons(t *testing.T) {
	for _, tc := range []struct {
		err  error
		want string
	}{
		{fmt.Errorf("%w (HTTP 404): missing input", protocol.ErrRejected), "missing input"},
		{errors.New("worker /work returned HTTP 503: overloaded"), "HTTP 503"},
		{context.DeadlineExceeded, "timed out"},
		{context.Canceled, "disappeared"},
		{&url.Error{Op: "Post", URL: "http://endpoint/work", Err: errors.New("connection refused")}, "connection refused"},
	} {
		if got := failureReason(tc.err); !strings.Contains(got, tc.want) || strings.Contains(got, "endpoint") {
			t.Fatal(got)
		}
	}
}

type cancelAtClaim struct {
	*inventory
	f        *fixture
	released bool
}

func (r *cancelAtClaim) BeginDispatch(runtime.Instance) (func(), bool) {
	if _, err := r.f.source.store.Cancel("race"); err != nil {
		r.f.t.Fatal(err)
	}
	return func() { r.released = true }, true
}

func TestCancellationBetweenCountAndClaim(t *testing.T) {
	f := setup(t, 1, 1)
	r := &cancelAtClaim{inventory: f.rt, f: f}
	f.runtime = r
	i, _ := r.Create(f.ctx, "one")
	f.enqueue("race")
	f.tick(1)
	// Like Run, consume a late readiness reply before checking the first
	// dispatch. Never repeat a tick that already attempted the claim.
	if f.workers[i.UID].probe != nil {
		select {
		case p := <-f.probed:
			p.finished = true
		case <-time.After(time.Second):
			t.Fatal("missing readiness reply")
		}
		f.tick(1)
	}
	if s := f.Snapshot(); !r.released || s.Queued != 0 || s.Target != 0 || f.job("race").Attempts != 0 {
		t.Fatal("stale queue observation after cancellation", s)
	}
}

type pendingAllocation struct {
	*inventory
	canceled string
}

func (a *pendingAllocation) CancelPending(_ context.Context, i runtime.Instance) error {
	a.canceled = i.UID
	return nil
}

func TestWithdrawUnstartedAfterCancel(t *testing.T) {
	f := setup(t, 1, 1)
	a := &pendingAllocation{inventory: f.rt}
	f.runtime = a
	f.policy.StartupTimeout = 2 * time.Second
	f.enqueue("cancel")
	f.tick(0)
	f.rt.items[0].URL = ""
	f.tick(1)
	if _, err := f.source.store.Cancel("cancel"); err != nil {
		t.Fatal(err)
	}
	f.tick(2)
	f.tick(3) // Observe the withdrawal acknowledgment.
	if a.canceled != f.rt.items[0].UID || f.Snapshot().Draining != 1 || f.ctl.stops != 0 {
		t.Fatal(a.canceled, f.Snapshot())
	}
}

func TestRecoveredPendingRequiresRuntimeProof(t *testing.T) {
	f := setup(t, 1, 1)
	r := &pendingAllocation{inventory: f.rt}
	f.runtime = r
	f.rt.items = []runtime.Instance{{ID: "old", UID: "old-uid"}}
	f.tick(0)
	f.tick(59)
	if r.canceled != "" {
		t.Fatal("withdrew before startup timeout")
	}
	f.tick(60)
	f.tick(60) // Observe the withdrawal acknowledgment.
	if r.canceled != "old-uid" || f.Snapshot().Draining != 1 || f.Snapshot().Workers != 1 {
		t.Fatal("pending UID must be withdrawn and counted until gone", r.canceled, f.Snapshot())
	}
	f.rt.items = nil
	f.tick(61)
	if f.Snapshot().Workers != 0 {
		t.Fatal(f.Snapshot())
	}
}

func TestLostCreateReplyDoesNotPublishZero(t *testing.T) {
	f := setup(t, 1, 1)
	f.rt.createErr = context.DeadlineExceeded
	f.enqueue("waiting")
	f.tick(0)
	if _, err := f.source.store.Cancel("waiting"); err != nil {
		t.Fatal(err)
	}
	if v := f.Snapshot(); v.Starting == 0 {
		t.Fatal("missing ambiguous launch", v)
	}
	f.rt.listErr = errors.New("offline")
	f.tick(1)
	if v := f.Snapshot(); v.InventoryError == "" || v.Starting == 0 {
		t.Fatal(v)
	}
	f.rt.listErr = nil
	f.tick(2)
	if v := f.Snapshot(); v.Starting != 0 || v.Workers != 0 || v.Target != 0 || v.InventoryError != "" {
		t.Fatal(v)
	}
}
