package pool

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/wals5/scaletozero/internal/jobs"
	"github.com/wals5/scaletozero/internal/runtime"
)

// Wait only for observable transitions. None of these tests depend on a
// certain number of scheduler passes fitting into a wall-clock interval.
func (f *fixture) await(ready func() bool) {
	f.t.Helper()
	timeout := time.NewTimer(4 * time.Second)
	defer timeout.Stop()
	for !ready() {
		select {
		case <-timeout.C:
			f.t.Fatalf("scheduler stalled: %+v", f.Snapshot())
		case <-time.After(time.Millisecond):
		}
	}
}

func (f *fixture) runLongInterval() {
	f.t.Helper()
	f.interval = time.Hour
	ctx, cancel := context.WithCancel(f.ctx)
	done := make(chan error, 1)
	go func() { done <- f.Run(ctx) }()
	f.t.Cleanup(func() {
		cancel()
		if err := <-done; err != nil {
			f.t.Error(err)
		}
	})
	f.await(func() bool { return !f.Snapshot().ObservedAt.IsZero() })
}

// The first post-start list and first create fail. The successful create
// cannot accept work until a later observation discovers its address.
type delayedInventory struct {
	*inventory
	lists int
}

func (r *delayedInventory) List(ctx context.Context) ([]runtime.Instance, error) {
	r.lists++
	if r.lists == 2 {
		return nil, errors.New("temporary inventory failure")
	}
	if len(r.items) == 1 && r.items[0].URL == "" {
		starting := r.items[0]
		r.items[0].URL = "http://worker"
		return []runtime.Instance{starting}, nil
	}
	return r.inventory.List(ctx)
}

func (r *delayedInventory) Create(ctx context.Context, id string) (runtime.Instance, error) {
	if len(r.created) == 0 {
		r.created = append(r.created, id)
		return runtime.Instance{}, errors.New("temporary create failure")
	}
	i, err := r.inventory.Create(ctx, id)
	r.items[0].URL, i.URL = "", ""
	return i, err
}

func TestRunWakesForBurstStartupCompletionAndRetry(t *testing.T) {
	f := setup(t, 1, 1)
	f.runtime = &delayedInventory{inventory: f.rt}
	f.runLongInterval()
	for _, id := range []string{"a", "b", "c"} {
		f.enqueue(id)
	}
	for _, id := range []string{"a", "b", "c"} {
		f.await(func() bool { return f.job(id).State == jobs.Running })
		f.ctl.release <- nil
	}
	f.await(func() bool { return f.Snapshot().Counts == (jobs.Counts{}) })
	f.enqueue("retry")
	f.await(func() bool { return f.job("retry").State == jobs.Running })
	first := f.job("retry")
	f.ctl.release <- errors.New("retryable failure")
	f.await(func() bool { return f.job("retry").Attempts == 2 })
	if second := f.job("retry"); second.Attempt == first.Attempt || second.State != jobs.Running {
		t.Fatal("retry did not receive a new attempt", second)
	}
	f.ctl.release <- nil
	f.await(func() bool { return f.job("retry").State == jobs.Succeeded })
}

type restoringInventory struct{ *inventory }

func (r restoringInventory) SetStandby(_ context.Context, _ runtime.Instance, reduced bool) {
	r.items[0].Standby = reduced
}

func TestRunRestoresWithoutRuntimeNotifications(t *testing.T) {
	f := setup(t, 1, 1)
	f.rt.Create(f.ctx, "small")
	f.rt.items[0].Standby = true
	r := restoringInventory{f.rt}
	f.runtime, f.standby = r, r
	f.runLongInterval()
	f.enqueue("restore")
	f.await(func() bool { return f.job("restore").State == jobs.Running })
	if j := f.job("restore"); j.Attempts != 1 || j.Worker != "small" {
		t.Fatal(j)
	}
	f.ctl.release <- nil
	f.await(func() bool { return f.job("restore").State == jobs.Succeeded })
}

type notifyingInventory struct {
	*inventory
	changed chan struct{}
	ready   atomic.Bool
}

func (r *notifyingInventory) Changes() <-chan struct{} { return r.changed }

func (r *notifyingInventory) List(context.Context) ([]runtime.Instance, error) {
	i := r.items[0]
	i.Maintenance = !r.ready.Load()
	return []runtime.Instance{i}, nil
}

func TestRunRuntimeChangeWakesIdlePool(t *testing.T) {
	f := setup(t, 1, 1)
	f.rt.Create(f.ctx, "moving")
	r := &notifyingInventory{inventory: f.rt, changed: make(chan struct{}, 1)}
	f.runtime = r
	f.runLongInterval()
	if s := f.Snapshot(); s.Ready != 0 || s.Workers != 1 {
		t.Fatal(s)
	}
	r.ready.Store(true)
	r.changed <- struct{}{}
	f.await(func() bool { return f.Snapshot().Ready == 1 })
	close(r.changed)
}

func TestNextCheckBacksOffAndSleepsThroughStableIdle(t *testing.T) {
	f, r := withStandby(t, 1, 10*time.Second)
	f.interval = time.Hour
	now := time.Unix(0, 0)
	if got := f.nextCheck(now, now, 0); got.Sub(now) != f.interval {
		t.Fatal("idle scheduler polling early", got)
	}
	var delay time.Duration
	for _, ms := range []time.Duration{25, 50, 100, 200, 400, 500, 500} {
		delay = backoff(delay)
		if got := f.nextCheck(now, now, delay); got.Sub(now) != ms*time.Millisecond {
			t.Fatal("unexpected pending delay", got.Sub(now))
		}
	}
	r.Create(f.ctx, "idle")
	f.tick(0)
	if got := f.nextCheck(now, now, 0); got.Sub(now) != f.policy.StandbyAfter {
		t.Fatal("lost standby deadline", got)
	}
	f.tick(10)
	later := now.Add(10 * time.Second)
	if got := f.nextCheck(later, later, 0); got.Sub(now) != f.policy.IdleTimeout {
		t.Fatal("lost drain deadline", got)
	}
}
