package vmruntime

import (
	"context"
	"errors"
	"net"
	"slices"
	"testing"
	"time"

	"github.com/wals5/scaletozero/internal/vm/network"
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
	m.auto = nil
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
	// A smaller worker ID must not keep another eligible worker on
	// the same host from relieving pressure.
	_, other := testMachine()
	other.instance.ID, other.instance.UID = "z", "other"
	other.host, other.requests, other.auto = "a", 1, nil
	r.vms["z"] = other
	m.manualLowRAM = true
	if got := r.planMove(t.Context()); got.id != "z" {
		t.Fatal("manual reduction blocked an eligible worker", got)
	}
	if err := r.migrate(t.Context(), plan); !errors.Is(err, ErrConflict) {
		t.Fatal("stale plan after manual reduction", err)
	}
	delete(r.vms, "z")
	m.manualLowRAM = false
	m.requests = 0
	if err := r.migrate(t.Context(), plan); !errors.Is(err, ErrConflict) {
		t.Fatal(err)
	}
	m.requests = 1
	m.spec.MemoryMiB = 512
	m.auto = &autoControl{}
	m.reduced = true
	for _, stats := range []PressureStatus{
		{State: "adjusting", Size: Size{2, 512}},
		{State: "unavailable", Size: Size{2, 512}},
		{State: "watching", Size: Size{2, 448}},
	} {
		m.auto.stats = stats
		none()
		if err := r.migrate(t.Context(), plan); !errors.Is(err, ErrConflict) {
			t.Fatal("stale migration plan", stats, err)
		}
	}
	m.auto.stats = PressureStatus{State: "watching", Size: Size{1, 512}}
	if got := r.planMove(t.Context()); got != plan {
		t.Fatal("CPU-only change prevented automatic migration", got)
	}
	m.reduced = false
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

func TestOnlyExplicitRejectionsDiscardTemplate(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	for _, failure := range []error{node.ErrInvalidSpec, node.ErrCapacity, context.DeadlineExceeded, errors.New("host unavailable")} {
		cfg := Config{Initial: "a", Fallbacks: []string{"b"}, Hosts: map[string]node.Host{
			"a": launchFunc(func(context.Context, node.Spec) (node.Machine, error) { return nil, node.ErrInvalidSpec }),
			"b": launchFunc(func(context.Context, node.Spec) (node.Machine, error) { return nil, failure }),
		}}
		var spec node.Spec
		spec.Guest.Template = true
		_, _, err := cfg.place(ctx, &spec, nil)
		if !errors.Is(err, failure) || errors.Is(err, errTemplateRejected) != (failure == node.ErrInvalidSpec) {
			t.Fatal(failure, err)
		}
	}
}

type placementNIC struct {
	node.Machine
	link net.Conn
}

func (m placementNIC) Dial(context.Context, string) (net.Conn, error) { return m.link, nil }

func TestRejectedTemplateCanBootColdOnOnlyReachableHost(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	router, peer := net.Pipe()
	defer peer.Close()
	gw := &network.Gateway{Switch: network.NewSwitch(router)}
	defer gw.Switch.Close()
	link, guest := net.Pipe()
	defer guest.Close()
	calls := 0
	cfg := Config{Initial: "a", Fallbacks: []string{"b"}, Hosts: map[string]node.Host{
		"a": launchFunc(func(_ context.Context, s node.Spec) (node.Machine, error) {
			calls++
			if s.Guest.Template {
				return nil, node.ErrInvalidSpec
			}
			if s.Incoming || s.Guest.ID != s.ID {
				t.Fatal("cold boot retained template identity", s)
			}
			return placementNIC{link: link}, nil
		}),
		"b": launchFunc(func(context.Context, node.Spec) (node.Machine, error) {
			t.Error("waited for an unavailable host despite available cold capacity")
			return nil, context.DeadlineExceeded
		}),
	}}
	cache := template{ready: true, id: "template", mac: "template-mac"}
	spec := node.Spec{ID: "worker"}
	cache.plan(&spec)
	host, _, err := cfg.place(ctx, &spec, gw)
	if err != nil || host != "a" || spec.Guest.Template || calls != 2 {
		t.Fatal(host, spec, calls, err)
	}
	cache.release()
	if cache.plan(&node.Spec{ID: "next"}) != restoreTemplate {
		t.Fatal("discarded the image for other workers")
	}
}
