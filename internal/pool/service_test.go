package pool

import (
	"context"
	"testing"
	"time"

	"github.com/wals5/scaletozero/internal/endpoint"
	"github.com/wals5/scaletozero/internal/jobs"
	"github.com/wals5/scaletozero/internal/protocol"
	"github.com/wals5/scaletozero/internal/runtime"
)

type gatedDrain struct {
	*fakeWorkers
	started, unblock chan struct{}
}

func (d *gatedDrain) Drain(ctx context.Context, i runtime.Instance) error {
	close(d.started)
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-d.unblock:
		return d.fakeWorkers.Drain(ctx, i)
	}
}

func TestSlowDrainDoesNotBlockNewClaims(t *testing.T) {
	f := setup(t, 2, 1)
	d := &gatedDrain{f.ctl, make(chan struct{}), make(chan struct{})}
	f.client = d
	f.rt.Create(f.ctx, "old")
	f.tick(0)
	step := func(seconds int64) {
		t.Helper()
		ctx, cancel := context.WithTimeout(f.ctx, 2*time.Second)
		t.Cleanup(cancel)
		if _, err := f.step(ctx, func() time.Time { return time.Unix(seconds, 0) }); err != nil || ctx.Err() != nil {
			t.Fatal(err, ctx.Err())
		}
	}
	step(60)
	select {
	case <-d.started:
	case <-time.After(time.Second):
		t.Fatal("missing drain")
	}
	f.enqueue("new")
	step(61)
	step(62)
	if j := f.job("new"); j.State != jobs.Running || j.Worker == "old" {
		t.Fatal(j)
	}
	close(d.unblock)
	f.tick(63)
	f.ctl.release <- nil
	f.commit()
	if f.ctl.stops != 1 {
		t.Fatal("unexpected stop count", f.ctl.stops)
	}
}

type cancelDuringLaunch struct {
	*inventory
	cancel context.CancelFunc
	wait   chan error
}

func (r *cancelDuringLaunch) Create(ctx context.Context, id string) (runtime.Instance, error) {
	if len(r.created) == 0 {
		r.cancel()
		for range 3 {
			if err := <-r.wait; err != context.Canceled {
				return runtime.Instance{}, err
			}
		}
	}
	return r.inventory.Create(ctx, id)
}

func TestCanceledBurstDoesNotKeepLaunching(t *testing.T) {
	f := setup(t, 3, 1)
	ctx, cancel := context.WithCancel(f.ctx)
	defer cancel()
	rt := &cancelDuringLaunch{f.rt, cancel, make(chan error, 3)}
	m := endpoint.New(3, 5*time.Second)
	controller, err := NewService(m, rt, f.ctl, f.policy, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	f.Controller = controller
	for range 3 {
		go func() { _, err := m.Acquire(ctx); rt.wait <- err }()
	}
	f.await(func() bool { queued, _ := m.Counts(); return queued == 3 })
	f.tick(0)
	if v := f.Snapshot(); len(rt.created) != 1 || v.Queued != 0 || v.Target != 0 {
		t.Fatal("issued launches after cancellation", rt.created, v)
	}
	f.tick(1)
	f.tick(61)
	if f.ctl.stops != 1 {
		t.Fatal("first launch did not retire")
	}
}

type blockedProbe struct {
	*fakeWorkers
	started chan struct{}
}

func (p blockedProbe) Status(ctx context.Context, i runtime.Instance) (protocol.Status, error) {
	if i.ID == "slow" {
		close(p.started)
		<-ctx.Done()
		return protocol.Status{}, ctx.Err()
	}
	return p.fakeWorkers.Status(ctx, i)
}

func TestHealthyServiceWhilePeerProbeBlocked(t *testing.T) {
	f := setup(t, 2, 1)
	f.rt.Create(f.ctx, "slow")
	f.rt.Create(f.ctx, "healthy")
	m := endpoint.New(2, time.Second)
	p := blockedProbe{f.ctl, make(chan struct{})}
	c, err := NewService(m, f.rt, p, f.policy, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(f.ctx)
	done := make(chan error, 1)
	go func() { done <- c.Run(ctx) }()
	defer func() {
		cancel()
		if err := <-done; err != nil {
			t.Error(err)
		}
	}()
	select {
	case <-p.started:
	case <-time.After(time.Second):
		t.Fatal("missing status probe")
	}
	for range 2 {
		l, err := m.Acquire(ctx)
		if err != nil {
			t.Fatal("healthy peer blocked", err, c.Snapshot())
		}
		if l.ID != "healthy" {
			t.Fatal("assigned without a status sample", l.ID)
		}
		l.Release()
	}
}
