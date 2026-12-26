package vmruntime

import (
	"context"
	"errors"
	"slices"
	"testing"

	"github.com/wals5/scaletozero/internal/vm/node"
)

type reportedHost struct {
	node.Host
	capacity node.Capacity
	err      error
}

func (h *reportedHost) Capacity(context.Context) (node.Capacity, error) {
	return h.capacity, h.err
}

func TestCapacityPlacement(t *testing.T) {
	a := &reportedHost{capacity: node.Capacity{CPUs: 8, MemoryMiB: 2048, AvailableMiB: 512}}
	b := &reportedHost{capacity: node.Capacity{CPUs: 4, MemoryMiB: 1024, AvailableMiB: 4096}}
	cfg := Config{Initial: "a", Fallbacks: []string{"b"}, Hosts: map[string]node.Host{"a": a, "b": b, "manual": node.Local{}}, CPUs: 2, MemoryMiB: 512, Placement: "capacity"}
	if err := cfg.CheckPlacement(t.Context()); err != nil {
		t.Fatal(err)
	}
	expect := func(want ...string) {
		t.Helper()
		hosts, err := cfg.candidates(t.Context())
		if !slices.Equal(hosts, want) || len(want) == 0 && !errors.Is(err, node.ErrCapacity) || len(want) > 0 && err != nil {
			t.Fatal(hosts, err)
		}
	}
	expect("b", "a")
	a.capacity.AvailableMiB = 1024
	expect("a", "b")
	a.capacity.ReservedCPUs = 8
	expect("b")
	b.capacity.ReservedMiB = 1024
	expect()
	if err := cfg.CheckPlacement(t.Context()); err != nil {
		t.Fatal("temporary occupancy failed preflight", err)
	}
	a.err = errors.New("node unavailable")
	b.capacity.ReservedMiB = 0
	if err := cfg.CheckPlacement(t.Context()); !errors.Is(err, a.err) {
		t.Fatal(err)
	}
	expect("b")
	a.err = nil
	a.capacity.CPUs = 1
	a.capacity.ReservedCPUs = 0
	if err := cfg.CheckPlacement(t.Context()); err == nil {
		t.Fatal("budget cannot fit VM")
	}
	expect("b")
	cfg.Placement = "invalid"
	if err := cfg.validatePlacement(); err == nil {
		t.Fatal("invalid mode accepted")
	}
	cfg.Placement = "capacity"
	cfg.Fallbacks = []string{"manual"}
	if err := cfg.validatePlacement(); err == nil {
		t.Fatal("missing reporter")
	}
	cfg.Fallbacks = nil
	cfg.Placement = "balance"
	if err := cfg.validatePlacement(); err == nil {
		t.Fatal("no balance target")
	}
	cfg.Placement = "ordered"
	if err := cfg.CheckPlacement(t.Context()); err != nil {
		t.Fatal(err)
	}
}

func TestBalanceAvoidsUnnecessaryMoves(t *testing.T) {
	r, m := testMachine()
	a := &reportedHost{capacity: node.Capacity{CPUs: 4, MemoryMiB: 1024, AvailableMiB: 2048, ReservedCPUs: 4, ReservedMiB: 1024}}
	b := &reportedHost{capacity: node.Capacity{CPUs: 4, MemoryMiB: 1024, AvailableMiB: 2048}}
	r.config = Config{Initial: "a", Fallbacks: []string{"b"}, Hosts: map[string]node.Host{"a": a, "b": b}, CPUs: 2, MemoryMiB: 512, Placement: "balance"}
	m.host = "a"
	none := func() {
		t.Helper()
		if got := r.planMove(t.Context()); got != (move{}) {
			t.Fatal(got)
		}
	}
	none()
	m.requests = 1
	plan := r.planMove(t.Context())
	if plan.from != "a" || plan.to != "b" || plan.uid != m.instance.UID {
		t.Fatal(plan)
	}
	m.requests = 0
	if err := r.migrate(t.Context(), plan); !errors.Is(err, ErrConflict) {
		t.Fatal(err)
	}
	m.requests = 1
	b.capacity.ReservedCPUs = 2
	none() // would merely exchange the saturated host
	a.capacity.AvailableMiB = 100
	if got := r.planMove(t.Context()); got != plan {
		t.Fatal("low memory", got)
	}
	b.err = errors.New("report failed")
	none()
	b.err = nil
	b.capacity.AvailableMiB = 600 // would turn the destination into the next pressure source
	none()
	b.capacity.AvailableMiB = 2048
	m.standby = true
	none()
	m.standby = false
	m.operation = "migrate"
	none()
	m.operation = ""
	// After cutover each node has one free slot. The migration cannot
	// be immediately reversed merely because a/b have reordered.
	m.host = "b"
	a.capacity.ReservedCPUs, a.capacity.ReservedMiB, a.capacity.AvailableMiB = 2, 512, 2048
	none()
}
