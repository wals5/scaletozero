package node

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"sync"
)

// Capacity is a point-in-time report. Only Launch can commit a reservation.
// Allocatable limits are operator budgets for this daemon, excluding OS and
// QEMU overhead. AvailableMiB is the kernel's separate MemAvailable estimate.
type Capacity struct {
	CPUs         int   `json:"cpus"`
	MemoryMiB    int64 `json:"memory_mib"`
	ReservedCPUs int   `json:"reserved_cpus"`
	ReservedMiB  int64 `json:"reserved_mib"`
	AvailableMiB int64 `json:"available_mib"`
}

type Reporter interface {
	Capacity(context.Context) (Capacity, error)
}

var ErrCapacity = errors.New("insufficient VM host capacity")

func (c Capacity) Valid() bool {
	return c.CPUs > 0 && c.MemoryMiB >= MinMemoryMiB && c.AvailableMiB >= 0 &&
		c.ReservedCPUs >= 0 && c.ReservedCPUs <= c.CPUs &&
		c.ReservedMiB >= 0 && c.ReservedMiB <= c.MemoryMiB
}

func (c Capacity) Slots(cpus int, memoryMiB int64) int64 {
	if !c.Valid() || cpus < 1 || memoryMiB < MinMemoryMiB {
		return 0
	}
	return min(int64((c.CPUs-c.ReservedCPUs)/cpus), (c.MemoryMiB-c.ReservedMiB)/memoryMiB, c.AvailableMiB/memoryMiB)
}

type budget struct {
	host   Host
	mu     sync.Mutex
	report Capacity
}

// WithCapacity shares a single ledger across all controllers using a daemon.
// Charge both source and target during pre-copy, including incoming snapshots.
func WithCapacity(host Host, cpus int, memoryMiB int64) (Host, error) {
	b := &budget{host: host, report: Capacity{CPUs: cpus, MemoryMiB: memoryMiB}}
	if host == nil || !b.report.Valid() {
		return nil, fmt.Errorf("set both --capacity-cpus (positive) and --capacity-memory-mib (at least %d)", MinMemoryMiB)
	}
	return b, nil
}

func (b *budget) snapshot() (Capacity, error) {
	data, err := os.ReadFile("/proc/meminfo")
	if err != nil {
		return Capacity{}, err
	}
	for row := range strings.SplitSeq(string(data), "\n") {
		if !strings.HasPrefix(row, "MemAvailable:") {
			continue
		}
		var kb int64
		var unit string
		if n, err := fmt.Sscanf(row, "MemAvailable: %d %s", &kb, &unit); err == nil && n == 2 && unit == "kB" && kb >= 0 {
			c := b.report
			c.AvailableMiB = kb / 1024
			return c, nil
		}
	}
	return Capacity{}, errors.New("missing host MemAvailable")
}

func (b *budget) Capacity(context.Context) (Capacity, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.snapshot()
}

func (b *budget) Launch(ctx context.Context, spec Spec) (Machine, error) {
	b.mu.Lock()
	c, err := b.snapshot()
	if err != nil || c.Slots(spec.CPUs, spec.MemoryMiB) == 0 {
		b.mu.Unlock()
		return nil, errors.Join(ErrCapacity, err)
	}
	b.report.ReservedCPUs += spec.CPUs
	b.report.ReservedMiB += spec.MemoryMiB
	b.mu.Unlock()

	release := func() {
		b.mu.Lock()
		defer b.mu.Unlock()
		b.report.ReservedCPUs -= spec.CPUs
		b.report.ReservedMiB -= spec.MemoryMiB
	}
	m, err := b.host.Launch(ctx, spec)
	if err != nil {
		release()
		return nil, err
	}
	return &reserved{m, sync.OnceValue(func() error {
		if err := m.Close(); err != nil {
			return err // No confirmation that memory or CPUs were released.
		}
		release()
		return nil
	})}, nil
}

type reserved struct {
	Machine
	close func() error
}

func (m *reserved) Close() error { return m.close() }
