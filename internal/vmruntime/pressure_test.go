package vmruntime

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/wals5/scaletozero/internal/runtime"
	"github.com/wals5/scaletozero/internal/scaling/pressure"
	"github.com/wals5/scaletozero/internal/vm/network"
)

func testMachine() (*Runtime, *machine) {
	i := runtime.Instance{ID: "worker", UID: "one"}
	m := &machine{instance: i, gw: &network.Gateway{Switch: &network.Switch{}}, auto: &autoControl{}}
	return &Runtime{vms: map[string]*machine{i.ID: m}}, m
}

func TestAdmissionAndAdjustmentAreMutuallyExclusive(t *testing.T) {
	r, m := testMachine()
	id := m.instance
	stale := id
	stale.UID = "old"
	if _, ok := r.BeginDispatch(stale); ok {
		t.Fatal("wrong UID admitted")
	}
	first, ok := r.BeginDispatch(id)
	if !ok {
		t.Fatal("first blocked")
	}
	m.operation = "sample"
	version := m.dispatchVersion
	second, ok := r.BeginDispatch(id)
	if !ok {
		t.Fatal("read-only pressure probe blocked dispatch")
	}
	if m.canAdjust(version, 1) || m.canAdjust(m.dispatchVersion, 1) {
		t.Fatal("claim in transit must block adjustment")
	}
	first()
	if m.canAdjust(version, 1) {
		t.Fatal("same active count hid a different claim")
	}
	if !m.canAdjust(m.dispatchVersion, 1) {
		t.Fatal("accepted claim prevented adjustment")
	}
	m.operation = "adjust"
	if _, ok := r.BeginDispatch(id); ok {
		t.Fatal("dispatch during active adjustment")
	}
	second()
	m.operation = ""
	m.reduced = true
	if _, ok := r.BeginDispatch(id); ok || m.requests != 0 {
		t.Fatal("reduced worker admitted new work")
	}
	m.reduced = false
	m.standby = true
	if _, ok := r.BeginDispatch(id); ok {
		t.Fatal("standby worker admitted new work")
	}
	m.standby = false
	r.closed = true
	if _, ok := r.BeginDispatch(id); ok {
		t.Fatal("admission after shutdown")
	}
}

func TestManualResizeChecksInFlightWorkAndFloor(t *testing.T) {
	p := &pressure.Policy{Min: pressure.Size{CPUs: 2, MemoryMiB: 256}}
	for _, tc := range []struct {
		cpus, active, requests int
		idleOnly, valid        bool
	}{
		{1, 0, 1, false, false}, {2, 1, 2, false, false}, {2, 0, 1, true, false},
		{1, 1, 1, false, false}, {2, 1, 1, false, true}, {2, 1, 1, true, false},
		{1, 0, 0, true, true},
	} {
		got := checkActivity(p, Size{tc.cpus, 512}, tc.active, tc.requests, tc.idleOnly)
		if (got == nil) != tc.valid || got != nil && !errors.Is(got, ErrConflict) {
			t.Fatal(tc, got)
		}
	}
}

func TestRejectedOperationsDoNotResetPressureCooldown(t *testing.T) {
	r, m := testMachine()
	m.host = "a"
	for range 5 {
		if err := r.Migrate(t.Context(), m.instance.ID, m.instance.UID, "a"); !errors.Is(err, ErrTarget) {
			t.Fatal(err)
		}
	}
	if m.auto.revision != 0 || m.operation != "" {
		t.Fatal("rejected migration falsely started cooldown")
	}
	r.changing(m)
	if m.auto.revision != 1 {
		t.Fatal("real adjustment did not invalidate old samples")
	}
}

func TestReadWaitHonorsCancellation(t *testing.T) {
	r, m := testMachine()
	m.operation = "sample"
	m.done = make(chan struct{})
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := r.begin(ctx, m.instance.ID, m.instance.UID, "inspect"); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	r.end(m)
	if _, err := r.begin(t.Context(), m.instance.ID, m.instance.UID, "inspect"); err != nil {
		t.Fatal(err)
	}
	go r.end(m)
	r.mu.Lock()
	defer r.mu.Unlock()
	if err := r.waitReadLocked(t.Context(), m); err != nil || m.operation != "" {
		t.Fatal(err)
	}
}

func TestManualMigrationVerifiesActiveMemoryReserve(t *testing.T) {
	p := pressure.Policy{Min: pressure.Size{CPUs: 1, MemoryMiB: 384}, Max: pressure.Size{CPUs: 2, MemoryMiB: 512}}
	for _, tc := range []struct {
		memory, available, free int64
		want                    bool
	}{
		{512, 70, 32, true}, // CPU only
		{448, 180, 96, true},
		{448, 179, 96, false},
		{448, 180, 95, false},
		{320, 200, 120, false},
		{0, 0, 0, false},
	} {
		s := pressure.Sample{Size: pressure.Size{CPUs: 1, MemoryMiB: tc.memory}, At: time.Now(), Active: 1, Admissions: 1, TotalTicks: 10, FreeMiB: tc.free, AvailableMiB: tc.available}
		if canMoveReduced(p, s) != tc.want {
			t.Fatal(tc)
		}
	}
}
