package endpoint

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"
)

func next(t *testing.T, m *Manager, ctx context.Context) <-chan *Lease {
	t.Helper()
	slot := make(chan *Lease, 1)
	go func() { l, _ := m.Acquire(ctx); slot <- l }()
	select {
	case <-m.Changes():
	case <-time.After(time.Second):
		t.Fatal("missed wake")
	}
	return slot
}

func TestFIFOAndClose(t *testing.T) {
	m := New(2, time.Minute)
	one, two := next(t, m, t.Context()), next(t, m, t.Context())
	if _, err := m.Acquire(t.Context()); err != ErrFull {
		t.Fatal(err)
	}
	if q, r := m.Counts(); q != 2 || r != 0 {
		t.Fatal(q, r)
	}
	if !m.Assign("uid", "first", "http://one", func() {}) || !m.Assign("uid", "first", "http://two", func() {}) || m.Assign("missing", "", "", nil) {
		t.Fatal("invalid reservations")
	}
	a, b := <-one, <-two
	if a.URL != "http://one" || b.URL != "http://two" || m.Active("uid") != 2 {
		t.Fatal(a, b)
	}
	a.Release()
	a.Release()
	if m.Active("uid") != 1 {
		t.Fatal("double release")
	}
	wait := next(t, m, t.Context())
	m.Close()
	if <-wait != nil {
		t.Fatal("closed waiter received a grant")
	}
	if _, err := m.Acquire(t.Context()); err != ErrClosed {
		t.Fatal(err)
	}
	b.Release()
	if q, r := m.Counts(); r != 0 || q != 0 {
		t.Fatal(q, r)
	}
}

func TestDeadlineAndGrantRace(t *testing.T) {
	if _, err := New(1, time.Millisecond).Acquire(t.Context()); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal(err)
	}
	for range 400 {
		ctx, cancel := context.WithCancel(t.Context())
		m := New(1, time.Minute)
		slot := next(t, m, ctx)
		var released atomic.Int32
		go cancel()
		if !m.Assign("uid", "id", "http://worker", func() { released.Add(1) }) {
			released.Add(1)
		}
		if l := <-slot; l != nil {
			l.Release()
		}
		if q, r := m.Counts(); q != 0 || r != 0 || m.Active("uid") != 0 || released.Load() != 1 {
			t.Fatal(q, r, released.Load())
		}
	}
}
