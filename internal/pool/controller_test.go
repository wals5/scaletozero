package pool

import (
	"context"
	"errors"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/wals5/scaletozero/internal/jobs"
	"github.com/wals5/scaletozero/internal/protocol"
	"github.com/wals5/scaletozero/internal/runtime"
	"github.com/wals5/scaletozero/internal/scaling"
)

// inventory deliberately acknowledges Delete without removing the instance.
// The caller must wait for absence in a subsequent List.
type inventory struct {
	items              []runtime.Instance
	created            []string
	deleted            []runtime.Instance
	listErr, createErr error
}

func (r *inventory) List(context.Context) ([]runtime.Instance, error) { return r.items, r.listErr }
func (r *inventory) Create(_ context.Context, id string) (runtime.Instance, error) {
	r.created = append(r.created, id)
	if r.createErr != nil {
		return runtime.Instance{}, r.createErr
	}
	i := runtime.Instance{ID: id, UID: id + "-uid", URL: "http://worker"}
	r.items = append(r.items, i)
	return i, nil
}
func (r *inventory) Delete(_ context.Context, i runtime.Instance) error {
	r.deleted = append(r.deleted, i)
	return nil
}

type fakeWorkers struct {
	mu                  sync.Mutex
	status              protocol.Status
	statusErr, drainErr error
	drains, stops       int
	release             chan error
}

func (w *fakeWorkers) Status(_ context.Context, i runtime.Instance) (protocol.Status, error) {
	s := w.status
	s.ID = i.ID
	return s, w.statusErr
}
func (w *fakeWorkers) Work(ctx context.Context, _ runtime.Instance, t protocol.Task) (protocol.Result, error) {
	select {
	case <-ctx.Done():
		return protocol.Result{}, ctx.Err()
	case err := <-w.release:
		return protocol.Result{Output: t.Output, Bytes: 12}, err
	}
}
func (w *fakeWorkers) Drain(context.Context, runtime.Instance) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.drains++
	return w.drainErr
}
func (w *fakeWorkers) Terminate(context.Context, runtime.Instance) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.stops++
	return nil
}

type fixture struct {
	*Controller
	rt  *inventory
	ctl *fakeWorkers
	ctx context.Context
	t   *testing.T
}

func setup(t *testing.T, maxWorkers, slots int) *fixture {
	s, err := jobs.Open(filepath.Join(t.TempDir(), "db"), 3)
	if err != nil {
		t.Fatal(err)
	}
	rt := &inventory{}
	ctl := &fakeWorkers{status: protocol.Status{Phase: protocol.Ready, Active: new(int), Slots: slots}, release: make(chan error, 10)}
	c, err := New(s, rt, ctl, scaling.Policy{MaxWorkers: maxWorkers, Slots: slots, IdleTimeout: time.Minute}, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	t.Cleanup(func() { cancel(); c.wg.Wait(); s.Close() })
	return &fixture{c, rt, ctl, ctx, t}
}
func (f *fixture) tick(seconds int) {
	f.t.Helper()
	f.at(time.Unix(int64(seconds), 0))
}

func (f *fixture) at(now time.Time) {
	f.t.Helper()
	if _, err := f.step(f.ctx, func() time.Time { return now }); err != nil {
		f.t.Fatal(err)
	}
	for f.retiring > 0 {
		select {
		case r := <-f.stopped:
			f.finishStop(r, now)
		case <-time.After(time.Second):
			f.t.Fatal("drain did not complete")
		}
	}
}
func (f *fixture) enqueue(id string) {
	f.t.Helper()
	if _, ok, err := f.source.store.Submit(id, "inputs/a"); !ok || err != nil {
		f.t.Fatal(err)
	}
}
func (f *fixture) commit() {
	f.t.Helper()
	select {
	case e := <-f.done:
		if err := f.finish(e); err != nil {
			f.t.Fatal(err)
		}
	case <-time.After(time.Second):
		f.t.Fatal("missing completion")
	}
}
func (f *fixture) job(id string) jobs.Job {
	f.t.Helper()
	j, err := f.source.store.Get(id)
	if err != nil {
		f.t.Fatal(err)
	}
	return j
}

func TestStaleEvidenceRestartsIdleInterval(t *testing.T) {
	f := setup(t, 1, 1)
	f.rt.Create(f.ctx, "one")
	f.tick(0)
	f.rt.listErr = errors.New("API offline")
	f.tick(60)
	f.rt.listErr = nil
	f.tick(120)
	f.ctl.statusErr = errors.New("timeout")
	f.tick(180)
	f.ctl.statusErr = nil
	f.tick(240)
	f.ctl.status.Active = nil
	f.tick(300)
	f.ctl.status.Active = new(int)
	f.tick(360)
	*f.ctl.status.Active = 1
	f.tick(420)
	*f.ctl.status.Active = 0
	f.tick(480)
	f.tick(539)
	if f.ctl.drains != 0 {
		t.Fatal("drained without continuous evidence")
	}
	f.tick(540)
	if f.ctl.stops != 1 || f.ctl.drains != 1 {
		t.Fatal("idle worker did not stop")
	}
}

func TestArrivalDuringDrainAndDelayedRemoval(t *testing.T) {
	f := setup(t, 1, 1)
	f.rt.Create(f.ctx, "old")
	f.tick(0)
	f.ctl.drainErr = errors.New("busy")
	f.tick(60)
	if f.ctl.stops != 0 || f.ctl.drains != 1 {
		t.Fatal("ignored drain refusal")
	}
	f.enqueue("a")
	f.tick(61) // old status still looks Ready
	if s := f.Snapshot(); s.Queued != 1 || s.Running != 0 || s.Draining != 1 || s.Workers != 1 {
		t.Fatal(s)
	}
	f.ctl.drainErr = nil
	f.tick(62)
	if f.ctl.stops != 1 || len(f.rt.deleted) != 0 {
		t.Fatal("incorrect shutdown order")
	}
	f.rt.items[0].Exited = true
	f.tick(63)
	if len(f.rt.deleted) != 1 || len(f.rt.created) != 1 || f.Snapshot().Workers != 1 {
		t.Fatal("released slot before UID disappeared")
	}
	f.rt.items[0].Deleting = true
	f.tick(64)
	f.rt.items = nil
	f.tick(65)
	f.tick(66)
	if j := f.job("a"); j.Worker == "old" || j.State != jobs.Running {
		t.Fatal(j)
	}
	f.ctl.release <- nil
	f.commit()
	if j := f.job("a"); j.State != jobs.Succeeded || j.Attempts != 1 {
		t.Fatal(j)
	}
}

type terminatingWorkers struct {
	*fakeWorkers
	probes int
}

func (w *terminatingWorkers) Status(ctx context.Context, i runtime.Instance) (protocol.Status, error) {
	w.probes++
	return w.fakeWorkers.Status(ctx, i)
}

func (w *terminatingWorkers) Terminate(context.Context, runtime.Instance) error {
	w.stops++
	if w.stops == 1 {
		return errors.New("lost termination response")
	}
	return nil
}

func TestConfirmedTerminationWaitsOnlyForRuntime(t *testing.T) {
	f := setup(t, 1, 1)
	ctl := &terminatingWorkers{fakeWorkers: f.ctl}
	f.client = ctl
	f.rt.Create(f.ctx, "old")
	f.tick(0)
	f.tick(60)
	f.tick(61)
	if ctl.probes != 3 || ctl.drains != 2 || ctl.stops != 2 {
		t.Fatal("unconfirmed termination was not retried", ctl.probes, ctl.drains, ctl.stops)
	}
	f.enqueue("next")
	f.tick(62)
	f.tick(63)
	if ctl.probes != 3 || ctl.drains != 2 || ctl.stops != 2 || f.job("next").Attempts != 0 {
		t.Fatal("contacted an acknowledged worker", ctl.probes, ctl.drains, ctl.stops)
	}
	f.rt.items[0].Exited = true
	f.tick(64)
	if len(f.rt.deleted) != 1 || len(f.rt.created) != 1 {
		t.Fatal("lost runtime cleanup or released the worker slot early")
	}
	f.rt.items = nil
	f.tick(65)
	f.tick(66)
	if j := f.job("next"); j.State != jobs.Running || j.Worker == "old" || ctl.probes != 4 {
		t.Fatal("new UID did not receive work", j)
	}
}

func TestAmbiguousCreateAndSlowStartup(t *testing.T) {
	f := setup(t, 2, 1)
	f.enqueue("a")
	f.rt.createErr = errors.New("API timeout")
	f.tick(0)
	f.rt.createErr = nil
	f.tick(1)
	if len(f.rt.created) != 2 || f.rt.created[0] != f.rt.created[1] {
		t.Fatal("unstable creation ID", f.rt.created)
	}
	f.rt.items[0].URL = ""
	f.tick(2)
	f.tick(60) // 59 seconds after a successful Create.
	if len(f.rt.items) != 1 {
		t.Fatal("counted starting worker twice")
	}
	f.tick(61)
	if s := f.Snapshot(); s.Unavailable != 1 || s.Workers != 2 {
		t.Fatal(s)
	}
	f.rt.items[1].URL = ""
	f.tick(63)
	f.tick(150)
	if len(f.rt.items) != 2 || len(f.rt.deleted) != 0 || f.ctl.stops != 0 {
		t.Fatal("exceeded max or deleted an unknown worker")
	}
}

func TestClaimsProtectCommitAndClassifyRetries(t *testing.T) {
	f := setup(t, 1, 2)
	f.enqueue("a")
	f.enqueue("b")
	f.enqueue("c")
	f.tick(0)
	f.tick(1)
	if s := f.Snapshot(); s.Target != 1 || s.Running != 2 || s.Queued != 1 {
		t.Fatal(s)
	}
	f.ctl.release <- protocol.ErrRejected
	f.commit()
	f.ctl.release <- errors.New("transient")
	f.commit()
	one, two := f.job("a"), f.job("b")
	if one.State == jobs.Queued {
		one, two = two, one
	}
	if one.State != jobs.Failed || two.State != jobs.Queued {
		t.Fatal(one, two)
	}
	f.tick(2)
	f.tick(100)
	f.tick(200)
	if f.ctl.drains != 0 || f.job(two.ID).Attempts != 2 {
		t.Fatal("lost in-flight claim")
	}
	for range 2 {
		f.ctl.release <- nil
		f.commit()
	}
	if f.job(two.ID).State != jobs.Succeeded || f.job("c").State != jobs.Succeeded {
		t.Fatal("retry failed")
	}
	f.tick(201)
	f.tick(261)
	if f.ctl.stops != 1 {
		t.Fatal(f.Snapshot())
	}
}

func TestLostWorkerCancelsCallAndRetriesNewAttempt(t *testing.T) {
	f := setup(t, 1, 1)
	f.enqueue("a")
	f.tick(0)
	f.tick(1)
	before := f.job("a")
	f.rt.items = nil
	f.tick(2)
	f.commit()
	f.tick(3)
	f.tick(4)
	after := f.job("a")
	if before.Attempt == after.Attempt || before.Worker == after.Worker || after.Attempts != 2 {
		t.Fatal(before, after)
	}
	f.ctl.release <- nil
	f.commit()
	if f.job("a").State != jobs.Succeeded {
		t.Fatal("failed replacement")
	}
}

func TestRunCommitsAndStops(t *testing.T) {
	f := setup(t, 1, 1)
	f.enqueue("test")
	// A recovered queue has durable work but no live submission notice.
	select {
	case <-f.source.store.Submitted():
	default:
		t.Fatal("missing submission notice")
	}
	f.ctl.release <- nil
	f.runLongInterval()
	f.await(func() bool { return f.job("test").State == jobs.Succeeded })
}

func TestMaintenanceDoesNotDrainOrClaim(t *testing.T) {
	f := setup(t, 2, 1)
	f.rt.Create(f.ctx, "moving")
	f.tick(0)
	f.rt.items[0].Maintenance = true
	f.tick(90)
	f.enqueue("a")
	f.tick(180)
	if s := f.Snapshot(); s.Ready != 0 || s.Queued != 1 || s.Workers != 1 || f.ctl.drains != 0 {
		t.Fatal(s)
	}
	f.rt.items[0].Maintenance = false
	f.tick(181)
	if j := f.job("a"); j.State != jobs.Running || j.Worker != "moving" {
		t.Fatal(j)
	}
	f.ctl.release <- nil
	f.commit()
}

type elasticInventory struct {
	*inventory
	reclaimed, restored []string
}

func (r *elasticInventory) SetStandby(_ context.Context, i runtime.Instance, reduced bool) {
	if reduced {
		r.reclaimed = append(r.reclaimed, i.ID)
	} else {
		r.restored = append(r.restored, i.ID)
	}
}

func withStandby(t *testing.T, maxWorkers int, after time.Duration) (*fixture, *elasticInventory) {
	t.Helper()
	f := setup(t, maxWorkers, 2)
	r := &elasticInventory{inventory: f.rt}
	p := f.policy
	p.StandbyAfter = after
	if _, err := New(f.source.store, f.rt, f.ctl, p, f.interval); after > 0 && err == nil {
		t.Fatal("enabled standby on an unsupported runtime")
	}
	c, err := New(f.source.store, r, f.ctl, p, f.interval)
	if err != nil {
		t.Fatal(err)
	}
	f.Controller = c
	ctx, cancel := context.WithCancel(f.ctx)
	f.ctx = ctx
	t.Cleanup(func() { cancel(); c.wg.Wait() })
	return f, r
}

func TestStandbyPreservesDrainDeadline(t *testing.T) {
	f, r := withStandby(t, 2, 10*time.Second)
	r.Create(f.ctx, "reduced")
	r.Create(f.ctx, "refused")
	f.tick(0)
	f.ctl.status.Active = nil
	f.tick(10)
	f.ctl.status.Active = new(int)
	f.tick(20)
	f.tick(29)
	if len(r.reclaimed) > 0 {
		t.Fatal("lost evidence", r.reclaimed)
	}
	f.tick(30)
	if len(r.reclaimed) != 2 {
		t.Fatal(r.reclaimed)
	}
	// One guest shrinks. The other has insufficient memory headroom.
	r.items[0].Standby = true
	f.ctl.status.AdmissionBlocked = true // A temporary hold preserves idle evidence.
	f.tick(79)
	if s := f.Snapshot(); s.Ready != 1 || s.Standby != 1 || f.ctl.drains != 0 || len(r.reclaimed) != 2 {
		t.Fatal(s, r.reclaimed)
	}
	f.ctl.status.AdmissionBlocked = false
	f.tick(80)
	if s := f.Snapshot(); s.Ready != 0 || s.Standby != 0 || s.Draining != 2 || f.ctl.stops != 2 {
		t.Fatal(s)
	}
}

func TestStandbyWaitsForVerifiedCapacity(t *testing.T) {
	f, r := withStandby(t, 3, 10*time.Second)
	for _, name := range []string{"c", "b", "a"} {
		r.Create(f.ctx, name)
		r.items[len(r.items)-1].Standby = true
	}
	f.enqueue("one")
	f.enqueue("two")
	f.tick(0)
	f.tick(1)
	if s := f.Snapshot(); s.Queued != 2 || s.Running != 0 || s.Workers != 3 || s.Standby != 3 || len(r.restored) != 2 || r.restored[0] != "a" || r.restored[1] != "a" {
		t.Fatal(s, r.restored)
	}
	f.enqueue("three")
	f.tick(2)
	if len(r.restored) != 4 || r.restored[3] != "b" {
		t.Fatal(r.restored)
	}
	r.items[1].Standby = false
	r.items[2].Retire = true
	f.tick(3)
	if s := f.Snapshot(); s.Running != 2 || s.Queued != 1 || s.Draining != 1 || s.Standby != 1 || f.ctl.stops != 1 || r.restored[len(r.restored)-1] != "c" {
		t.Fatal(s, r.restored)
	}
	if j := f.job("three"); j.Attempts != 0 {
		t.Fatal(j)
	}
	r.items[0].Standby = false
	f.tick(4)
	if j := f.job("three"); j.Attempts != 1 || j.Worker != "c" {
		t.Fatal(j)
	}
	for range 3 {
		f.ctl.release <- nil
		f.commit()
	}
}

func TestReducedWorkerRestoresWithStandbyDisabled(t *testing.T) {
	f, r := withStandby(t, 1, 0)
	r.Create(f.ctx, "busy")
	f.enqueue("one")
	f.enqueue("two")
	f.tick(0)
	r.items[0].Reduced = true
	f.enqueue("three")
	f.tick(60) // Both local claims still count even if the supervisor reports zero.
	f.ctl.release <- nil
	f.commit()
	*f.ctl.status.Active = 2
	f.tick(61) // A free local slot alone does not establish guest capacity.
	f.ctl.status.Active = nil
	f.tick(62)
	f.ctl.status.Active = new(int)
	*f.ctl.status.Active = 1
	r.items[0].Maintenance = true
	f.tick(63)
	if len(r.restored) != 0 || f.ctl.drains != 0 || f.job("three").Attempts != 0 {
		t.Fatal("disturbed a busy or unverified worker", f.Snapshot(), r.restored)
	}

	r.items[0].Maintenance = false
	f.tick(64)
	if len(r.restored) != 1 || r.restored[0] != "busy" || f.job("three").Attempts != 0 {
		t.Fatal("expected restoration before admission", r.restored, f.job("three"))
	}
	r.items[0].Standby = true // A restore is still pending.
	r.items[0].Reduced = false
	f.tick(65)
	if j := f.job("three"); j.State != jobs.Queued || j.Attempts != 0 {
		t.Fatal(j)
	}
	r.items[0].Standby = false
	f.tick(66)
	if j := f.job("three"); j.State != jobs.Running || j.Worker != "busy" || j.Attempts != 1 {
		t.Fatal(j)
	}
	r.items[0].Reduced = true
	for range 2 {
		f.ctl.release <- nil
		f.commit()
	}
	*f.ctl.status.Active = 0
	f.tick(70)
	f.tick(129)
	if len(r.reclaimed) != 0 || f.ctl.drains != 0 {
		t.Fatal("unexpected standby or early drain")
	}
	f.tick(130)
	if f.ctl.stops != 1 || len(r.reclaimed) != 0 {
		t.Fatal("reduced worker failed to drain directly", f.Snapshot())
	}
	r.items = nil
	f.tick(131)
	if s := f.Snapshot(); s.Workers != 0 || s.Target != 0 {
		t.Fatal(s)
	}
}

func TestRestoreUsesIdleCapacityBeforeActiveWorker(t *testing.T) {
	f, r := withStandby(t, 2, 10*time.Second)
	r.Create(f.ctx, "a")
	f.enqueue("running")
	f.tick(0)
	r.items[0].Reduced = true
	r.Create(f.ctx, "b")
	r.items[1].Standby = true
	f.enqueue("second")
	f.enqueue("third")
	f.tick(1)
	if len(r.restored) != 1 || r.restored[0] != "b" {
		t.Fatal("one idle worker could satisfy both requests", r.restored)
	}
	f.ctl.release <- nil
	f.commit()
	f.tick(2) // Worker a is now idle, but b is already restoring.
	if len(r.restored) != 2 || r.restored[1] != "b" {
		t.Fatal("switched workers during restoration", r.restored)
	}
	r.items[1].Standby = false
	f.tick(3)
	if f.job("second").Worker != "b" || f.job("third").Worker != "b" {
		t.Fatal("did not use the restored worker")
	}
	f.tick(13)
	if len(r.reclaimed) != 1 || r.reclaimed[0] != "a" {
		t.Fatal("idle reduced worker did not enter standby", r.reclaimed)
	}
}

func TestAdmissionFenceDefersClaimAndRestore(t *testing.T) {
	f, r := withStandby(t, 1, 10*time.Second)
	r.Create(f.ctx, "adjusting")
	f.enqueue("next")
	f.ctl.status.AdmissionBlocked = true
	f.tick(0) // The inventory may still show full size.
	r.items[0].Reduced = true
	f.tick(1)
	r.items[0].Standby = true
	f.tick(2)
	if j := f.job("next"); j.Attempts != 0 || j.State != jobs.Queued || len(r.restored) != 0 {
		t.Fatal("ignored the supervisor fence", j, r.restored)
	}
	f.ctl.status.AdmissionBlocked = false
	f.tick(3)
	if len(r.restored) != 1 || f.job("next").Attempts != 0 {
		t.Fatal("did not await restoration after release", r.restored)
	}
	r.items[0].Standby, r.items[0].Reduced = false, false
	f.tick(4)
	f.ctl.release <- nil
	f.commit()
	if j := f.job("next"); j.Attempts != 1 || j.State != jobs.Succeeded {
		t.Fatal(j)
	}
}

type guardedInventory struct {
	*inventory
	allow bool
}

func (r *guardedInventory) BeginDispatch(runtime.Instance) (func(), bool) { return func() {}, r.allow }

func TestMaintenanceAfterListDefersClaim(t *testing.T) {
	f := setup(t, 1, 1)
	r := &guardedInventory{inventory: f.rt}
	f.runtime = r
	r.Create(f.ctx, "one")
	f.enqueue("late")
	// The inventory still looks healthy while a concurrent API call has
	// already reserved this worker for maintenance.
	f.tick(0)
	if j := f.job("late"); j.Attempts != 0 || j.State != jobs.Queued || len(r.items) != 1 {
		t.Fatal(j)
	}
	r.allow = true
	f.tick(1)
	f.ctl.release <- nil
	f.commit()
	if j := f.job("late"); j.Attempts != 1 || j.State != jobs.Succeeded {
		t.Fatal(j)
	}
}

// Drive one inventory sample and all requested launches at a fixed time.
// Run uses the same transitions, polling again after each launch.
func (f *fixture) step(ctx context.Context, clock func() time.Time) (bool, error) {
	items, err := f.runtime.List(ctx)
	pending, err := f.applyList(ctx, items, err, clock, false)
	for err == nil && f.launching {
		select {
		case result := <-f.created:
			f.finishCreate(ctx, result, clock())
			if result.err != nil {
				return pending, nil
			}
			pending, err = f.schedule(ctx, clock)
		case <-ctx.Done():
			return false, ctx.Err()
		}
	}
	return pending, err
}
