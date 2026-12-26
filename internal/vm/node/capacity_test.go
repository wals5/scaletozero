package node

import (
	"context"
	"errors"
	"sync"
	"testing"
)

func TestCapacityReservationRace(t *testing.T) {
	host, err := WithCapacity(socketHost{t.TempDir(), make(chan *machine, 16)}, 2, 512)
	if err != nil {
		t.Fatal(err)
	}
	report := host.(Reporter)
	ctx := t.Context()
	check := func(cpus int, memory int64) {
		t.Helper()
		c, err := report.Capacity(ctx)
		if err != nil || !c.Valid() || c.ReservedCPUs != cpus || c.ReservedMiB != memory {
			t.Fatalf("unexpected ledger %+v, %v", c, err)
		}
	}
	// A failed launch cannot strand the admission.
	if _, err := host.Launch(ctx, Spec{CPUs: 2, MemoryMiB: 512}); err == nil || errors.Is(err, ErrCapacity) {
		t.Fatal(err)
	}
	check(0, 0)
	ch := make(chan Machine, 16)
	var wg sync.WaitGroup
	for range 16 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			m, err := host.Launch(ctx, Spec{UID: "uid", CPUs: 1, MemoryMiB: 256})
			if err == nil {
				ch <- m
			} else if !errors.Is(err, ErrCapacity) {
				t.Error(err)
			}
		}()
	}
	wg.Wait()
	close(ch)
	if len(ch) != 2 {
		t.Fatal("expected exactly two admissions", len(ch))
	}
	check(2, 512)
	for m := range ch {
		for range 4 {
			wg.Add(1)
			go func() {
				defer wg.Done()
				if err := m.Close(); err != nil {
					t.Error(err)
				}
			}()
		}
	}
	wg.Wait()
	check(0, 0)
}

func TestBudgetValidation(t *testing.T) {
	for _, spec := range []Spec{{CPUs: 0, MemoryMiB: 512}, {CPUs: -1, MemoryMiB: 512}, {CPUs: 2, MemoryMiB: 10}} {
		if _, err := WithCapacity(Local{}, spec.CPUs, spec.MemoryMiB); err == nil {
			t.Fatal(spec)
		}
	}
	c := Capacity{CPUs: 8, MemoryMiB: 4096, ReservedCPUs: 4, ReservedMiB: 1024, AvailableMiB: 2048}
	for _, tc := range []struct {
		cpus      int
		mem, want int64
	}{{0, 256, 0}, {1, 128, 0}, {1, 1024, 2}, {4, 256, 1}, {1, 4096, 0}} {
		if got := c.Slots(tc.cpus, tc.mem); got != tc.want {
			t.Fatal(tc, got)
		}
	}
	c.ReservedMiB = 4097
	if c.Valid() || c.Slots(1, 256) != 0 {
		t.Fatal(c)
	}
}

// Keep the ledger charged until the hypervisor confirms exit.
type blockedHost struct {
	Host
	Machine
	started, reaped chan struct{}
}

func (b *blockedHost) Launch(context.Context, Spec) (Machine, error) { return b, nil }
func (b *blockedHost) Close() error                                  { close(b.started); <-b.reaped; return nil }

func TestReservationHeldThroughReap(t *testing.T) {
	b := &blockedHost{started: make(chan struct{}), reaped: make(chan struct{})}
	host, err := WithCapacity(b, 2, 512)
	if err != nil {
		t.Fatal(err)
	}
	spec := Spec{CPUs: 2, MemoryMiB: 512}
	m, err := host.Launch(t.Context(), spec)
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- m.Close() }()
	<-b.started
	_, err = host.Launch(t.Context(), spec)
	close(b.reaped)
	if !errors.Is(err, ErrCapacity) {
		t.Fatal(err)
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	c, err := host.(Reporter).Capacity(t.Context())
	if err != nil || c.Slots(2, 512) != 1 {
		t.Fatal(c, err)
	}
}
