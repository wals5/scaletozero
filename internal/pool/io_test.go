package pool

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/wals5/scaletozero/internal/jobs"
	"github.com/wals5/scaletozero/internal/protocol"
	"github.com/wals5/scaletozero/internal/runtime"
)

// Hold a runtime RPC until shutdown. Healthy capacity must make progress
// independently. Only a blocked inventory read can prevent new assignments.
type heldRPC struct {
	op      string
	entered chan struct{}
	once    sync.Once
	arm     atomic.Bool
	changed chan struct{}
}

func (r *heldRPC) Changes() <-chan struct{} { return r.changed }
func (r *heldRPC) wait(ctx context.Context) error {
	r.once.Do(func() { close(r.entered) })
	<-ctx.Done()
	return ctx.Err()
}
func (r *heldRPC) List(ctx context.Context) ([]runtime.Instance, error) {
	if r.op == "list" && r.arm.Load() {
		return nil, r.wait(ctx)
	}
	items := []runtime.Instance{{ID: "healthy", UID: "healthy", URL: "http://worker"}}
	if r.op == "delete" || r.op == "withdraw" {
		items = append(items, runtime.Instance{ID: "old", UID: "old", Exited: r.op == "delete"})
	}
	return items, nil
}
func (r *heldRPC) Delete(ctx context.Context, _ runtime.Instance) error        { return r.wait(ctx) }
func (r *heldRPC) CancelPending(ctx context.Context, _ runtime.Instance) error { return r.wait(ctx) }
func (r *heldRPC) Create(ctx context.Context, _ string) (runtime.Instance, error) {
	return runtime.Instance{}, r.wait(ctx)
}

func TestRuntimeIOCannotBlockCompletion(t *testing.T) {
	for _, op := range []string{"list", "create", "delete", "withdraw"} {
		t.Run(op, func(t *testing.T) {
			f := setup(t, 2, 1)
			r := &heldRPC{op: op, entered: make(chan struct{}), changed: make(chan struct{}, 1)}
			f.runtime = r
			f.policy.StartupTimeout = 25 * time.Millisecond
			f.runLongInterval()
			f.enqueue("first")
			f.await(func() bool { return f.job("first").State == jobs.Running })
			r.arm.Store(true)
			r.changed <- struct{}{}
			f.enqueue("second")
			select {
			case <-r.entered:
			case <-time.After(2 * time.Second):
				t.Fatal("RPC did not start", f.Snapshot())
			}
			f.ctl.release <- nil
			f.await(func() bool { return f.job("first").State == jobs.Succeeded })
			if op == "list" {
				if j := f.job("second"); j.Attempts != 0 {
					t.Fatal("dispatch without inventory", j)
				}
				return
			}
			f.await(func() bool { return f.job("second").State == jobs.Running })
			if j := f.job("second"); j.Worker != "healthy" {
				t.Fatal("selected unavailable peer", j)
			}
			f.ctl.release <- nil
			f.await(func() bool { return f.job("second").State == jobs.Succeeded })
		})
	}
}

func TestLateProbeCannotCrossInventoryChange(t *testing.T) {
	for _, change := range []string{"maintenance", "address", "uid", "inventory error"} {
		t.Run(change, func(t *testing.T) {
			f := setup(t, 1, 1)
			i, _ := f.rt.Create(f.ctx, "one")
			f.tick(0)
			w := f.workers[i.UID]
			p := &statusProbe{uid: i.UID, finished: true, status: f.ctl.status, cancel: func() {}}
			w.probe = p
			f.ctl.status = protocol.Status{Phase: protocol.Starting, Active: new(int)}
			f.enqueue("pending")
			switch change {
			case "maintenance":
				f.rt.items[0].Maintenance = true
			case "address":
				f.rt.items[0].URL = "http://other"
			case "uid":
				f.rt.items[0].UID = "replacement"
			case "inventory error":
				f.rt.listErr = context.DeadlineExceeded
				f.tick(1)
				f.rt.listErr = nil
			}
			f.tick(2)
			if j := f.job("pending"); j.Attempts != 0 || f.Snapshot().Ready != 0 {
				t.Fatal("used stale readiness", j, f.Snapshot())
			}
		})
	}
}

type stagedProbes struct {
	*fakeWorkers
	gates map[string]chan struct{}
	calls atomic.Int32
}

func (p *stagedProbes) Status(ctx context.Context, i runtime.Instance) (protocol.Status, error) {
	p.calls.Add(1)
	select {
	case <-p.gates[i.ID]:
		return p.fakeWorkers.Status(ctx, i)
	case <-ctx.Done():
		return protocol.Status{}, ctx.Err()
	}
}

func TestLateRepliesDoNotTriggerAnotherProbeWave(t *testing.T) {
	f := setup(t, 2, 1)
	p := &stagedProbes{fakeWorkers: f.ctl, gates: map[string]chan struct{}{"a": make(chan struct{}), "b": make(chan struct{})}}
	f.client = p
	for id := range p.gates {
		f.rt.Create(f.ctx, id)
	}
	f.runLongInterval()
	close(p.gates["a"])
	f.await(func() bool { return f.Snapshot().Ready == 1 })
	close(p.gates["b"])
	f.await(func() bool { return f.Snapshot().Ready == 2 })
	if got := p.calls.Load(); got != 2 {
		t.Fatalf("late replies caused %d probes for two workers", got)
	}
}

func TestInFlightProbeKeepsReadinessButCannotAuthorizeWorkOrDrain(t *testing.T) {
	f := setup(t, 1, 1)
	f.rt.Create(f.ctx, "one")
	f.tick(0)
	p := &stagedProbes{fakeWorkers: f.ctl, gates: map[string]chan struct{}{"one": make(chan struct{})}}
	f.client = p
	f.tick(60)
	if s := f.Snapshot(); s.Ready != 1 || s.Starting != 0 || s.AvailableSlots != 0 || s.Draining != 0 {
		t.Fatal("stale evidence used during a probe", s)
	}
	f.enqueue("waiting")
	f.tick(61)
	if j := f.job("waiting"); j.Attempts != 0 {
		t.Fatal(j)
	}
	close(p.gates["one"])
	select {
	case result := <-f.probed:
		result.finished = true
	case <-time.After(time.Second):
		t.Fatal("missing reply")
	}
	f.tick(62)
	if j := f.job("waiting"); j.Attempts != 1 {
		t.Fatal(j)
	}
	f.ctl.release <- nil
	f.commit()
}

func TestPendingRemovalPreservesLaunchBackoff(t *testing.T) {
	f := setup(t, 1, 1)
	r := &pendingAllocation{inventory: f.rt}
	f.runtime = r
	f.enqueue("waiting")
	f.tick(0)
	f.rt.items[0].URL = ""
	f.tick(60)
	if r.canceled == "" {
		t.Fatal("did not withdraw")
	}
	f.rt.items = nil
	f.at(time.Unix(60, 1))
	v := f.Snapshot()
	if len(r.created) != 1 || v.LastLaunchError == "" || v.BlockedReason != "launch_backoff" || v.NextLaunchAt != time.Unix(60, 500000000) {
		t.Fatal("unbounded replacement", v)
	}
	f.at(v.NextLaunchAt)
	if len(r.created) != 2 || r.created[0] == r.created[1] {
		t.Fatal("expected a new UID after retry delay", r.created)
	}
}

// A read can begin with an empty pool, overlap creation, then return its
// old answer after the Create reply has been lost. Only a later read can
// settle the outcome.
type overlappingList struct {
	*inventory
	started, read, release, fresh chan struct{}
}

func (r *overlappingList) Create(ctx context.Context, id string) (runtime.Instance, error) {
	close(r.started)
	select {
	case <-ctx.Done():
		return runtime.Instance{}, ctx.Err()
	case <-r.read:
		return runtime.Instance{}, context.DeadlineExceeded
	}
}
func (r *overlappingList) List(ctx context.Context) ([]runtime.Instance, error) {
	select {
	case <-r.started:
	default:
		return nil, nil
	}
	select {
	case <-r.read:
		close(r.fresh)
		<-ctx.Done()
		return nil, ctx.Err()
	default:
		close(r.read)
		select {
		case <-r.release:
			return nil, nil
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
}
func TestReadOverlappingLostCreateCannotSettleZero(t *testing.T) {
	f := setup(t, 1, 1)
	r := &overlappingList{f.rt, make(chan struct{}), make(chan struct{}), make(chan struct{}), make(chan struct{})}
	f.runtime = r
	f.runLongInterval()
	f.enqueue("cancel")
	f.await(func() bool { return f.Snapshot().LastLaunchError != "" })
	if _, err := f.source.store.Cancel("cancel"); err != nil {
		t.Fatal(err)
	}
	close(r.release)
	select {
	case <-r.fresh:
	case <-time.After(time.Second):
		t.Fatal("missing fresh read")
	}
	if v := f.Snapshot(); v.Starting != 1 || v.Workers != 0 {
		t.Fatal("old read settled an uncertain launch", v)
	}
}
