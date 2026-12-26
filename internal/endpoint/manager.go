// Package endpoint coordinates live HTTP requests with a single pool.
// Only the pool grants leases. Waiters and request bodies never enter the
// durable job queue: a disconnected request must not be replayed.
package endpoint

import (
	"container/list"
	"context"
	"errors"
	"sync"
	"time"
)

var (
	ErrFull   = errors.New("endpoint queue full")
	ErrClosed = errors.New("endpoint closed")
)

type Provider interface {
	Acquire(context.Context) (*Lease, error)
}

type Lease struct {
	ID, URL   string
	OnRelease func()
	once      sync.Once
}

func (l *Lease) Release() {
	if l.OnRelease != nil {
		l.once.Do(l.OnRelease)
	}
}

type waiter struct {
	ctx   context.Context
	grant chan *Lease
}

type Manager struct {
	mu             sync.Mutex
	pending        list.List
	active         map[string]int // keyed by immutable runtime UID
	limit, running int
	timeout        time.Duration
	changed        chan struct{}
	closed         bool
}

func New(limit int, timeout time.Duration) *Manager {
	return &Manager{limit: limit, timeout: timeout, changed: make(chan struct{}, 1), active: make(map[string]int)}
}
func (m *Manager) Changes() <-chan struct{} { return m.changed }
func (m *Manager) notify() {
	select {
	case m.changed <- struct{}{}:
	default:
	}
}

func (m *Manager) Counts() (queued, running int) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.pending.Len(), m.running
}

func (m *Manager) Active(uid string) int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.active[uid]
}

func (m *Manager) Acquire(parent context.Context) (*Lease, error) {
	ctx, cancel := context.WithTimeout(parent, m.timeout)
	defer cancel()
	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		return nil, ErrClosed
	}
	if err := ctx.Err(); err != nil {
		m.mu.Unlock()
		return nil, err
	}
	if m.pending.Len() >= m.limit {
		m.mu.Unlock()
		return nil, ErrFull
	}
	w := waiter{ctx, make(chan *Lease, 1)}
	elem := m.pending.PushBack(w)
	m.mu.Unlock()
	m.notify()

	var lease *Lease
	select {
	case lease = <-w.grant:
	case <-ctx.Done():
		// Assign and cancellation may race. Remove the waiter or return a
		// concurrent grant to the pool, but never abandon an occupied slot.
		m.mu.Lock()
		m.pending.Remove(elem)
		m.mu.Unlock()
		select {
		case lease = <-w.grant:
		default:
		}
		m.notify()
	}
	if err := ctx.Err(); err != nil {
		if lease != nil {
			lease.Release()
		}
		return nil, err
	}
	if lease == nil {
		return nil, ErrClosed
	}
	return lease, nil
}

// Assign transfers ownership of finish (the runtime dispatch guard) to
// the lease only on success. It never waits on the network or a client.
func (m *Manager) Assign(uid, id, url string, finish func()) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	for m.pending.Len() != 0 {
		w := m.pending.Remove(m.pending.Front()).(waiter)
		if w.ctx.Err() != nil {
			continue
		}
		m.active[uid]++
		m.running++
		w.grant <- &Lease{ID: id, URL: url, OnRelease: func() {
			finish()
			m.mu.Lock()
			m.running--
			m.active[uid]--
			if m.active[uid] == 0 {
				delete(m.active, uid)
			}
			m.mu.Unlock()
			m.notify()
		}}
		return true
	}
	return false
}

func (m *Manager) Close() {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.closed = true
	for m.pending.Len() != 0 {
		close(m.pending.Remove(m.pending.Front()).(waiter).grant)
	}
}
