// Package runtime isolates worker provisioning from scheduling and dispatch.
package runtime

import "context"

type Instance struct {
	ID          string // unique for the lifetime of this worker
	UID         string // runtime-assigned identity, used as a delete precondition
	URL         string // empty until an address is available
	Exited      bool   // confirmed terminal
	Deleting    bool
	Retire      bool // request an orderly drain, even if new work is queued
	Reduced     bool // pressure-sized for existing work, restore before another claim
	Standby     bool // reduced capacity or transition, must be restored before dispatch
	Maintenance bool // temporarily skip dispatch and drain, retaining active claims
}

// List may overlap Create, Delete and CancelPending. Return an independent
// snapshot. A completed mutation is confirmed by a later inventory read.
// Implementations must respect cancellation so the pool can shut down.
type Runtime interface {
	List(ctx context.Context) ([]Instance, error)
	Create(ctx context.Context, id string) (Instance, error)
	Delete(ctx context.Context, instance Instance) error
}

// Standby is optional. SetStandby schedules a change without blocking the
// pool. A fresh List must confirm full capacity before any work is claimed.
type Standby interface {
	SetStandby(ctx context.Context, instance Instance, reduced bool)
}

// DispatchGuard registers a request before Claim so concurrent maintenance
// can account for work still in transit to the supervisor. On success, call
// finish once when the request returns or the claim is abandoned.
type DispatchGuard interface {
	BeginDispatch(instance Instance) (finish func(), ok bool)
}

// Notifier wakes the pool after asynchronous capacity changes. Coalesced
// events are hints. The next List and status probes are authoritative.
type Notifier interface {
	Changes() <-chan struct{}
}

// PendingCanceler can withdraw a failed launch only if the runtime can
// independently prove this exact worker has never accepted work.
type PendingCanceler interface {
	CancelPending(context.Context, Instance) error
}
