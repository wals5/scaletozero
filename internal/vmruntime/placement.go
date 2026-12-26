package vmruntime

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"time"

	"github.com/wals5/scaletozero/internal/vm/node"
)

func (cfg Config) validatePlacement() error {
	switch cfg.Placement {
	case "", "ordered":
		return nil
	case "balance":
		if len(cfg.Fallbacks) == 0 {
			return errors.New("balanced placement requires at least one fallback host")
		}
	case "capacity":
	default:
		return fmt.Errorf("unknown VM placement %q, use ordered, capacity or balance", cfg.Placement)
	}
	for _, name := range cfg.bootHosts() {
		if _, ok := cfg.Hosts[name].(node.Reporter); !ok {
			return fmt.Errorf("host %s does not support VM capacity reports", name)
		}
	}
	return nil
}

// A registry can also contain hosts intended only for manual migration.
func (cfg Config) bootHosts() []string { return append([]string{cfg.Initial}, cfg.Fallbacks...) }

type candidate struct {
	name string
	node.Capacity
	slots int64
	err   error
}

func (cfg Config) reports(ctx context.Context) []candidate {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	names := cfg.bootHosts()
	out := make([]candidate, len(names))
	var wg sync.WaitGroup
	for i, name := range names {
		wg.Add(1)
		go func() {
			defer wg.Done()
			c, err := cfg.Hosts[name].(node.Reporter).Capacity(ctx)
			if err == nil && (!c.Valid() || c.CPUs < cfg.CPUs || c.MemoryMiB < cfg.MemoryMiB) {
				err = fmt.Errorf("invalid or insufficient budget for %d CPUs and %d MiB", cfg.CPUs, cfg.MemoryMiB)
			}
			out[i] = candidate{name, c, c.Slots(cfg.CPUs, cfg.MemoryMiB), err}
		}()
	}
	wg.Wait()
	slices.SortStableFunc(out, func(a, b candidate) int { return cmp.Compare(b.slots, a.slots) })
	return out
}

// CheckPlacement validates the configured budgets, not transient occupancy.
// Only preflight requires every selected host to be reachable.
func (cfg Config) CheckPlacement(ctx context.Context) error {
	if err := cfg.validatePlacement(); err != nil || cfg.Placement == "" || cfg.Placement == "ordered" {
		return err
	}
	for _, c := range cfg.reports(ctx) {
		if c.err != nil {
			return fmt.Errorf("VM host %s: %w", c.name, c.err)
		}
	}
	return nil
}

func (cfg Config) candidates(ctx context.Context) ([]string, error) {
	if cfg.Placement == "" || cfg.Placement == "ordered" {
		return cfg.bootHosts(), nil
	}
	var hosts []string
	var failures error
	for _, c := range cfg.reports(ctx) {
		if c.err != nil {
			failures = errors.Join(failures, fmt.Errorf("VM host %s: %w", c.name, c.err))
		} else if c.slots > 0 {
			hosts = append(hosts, c.name)
		}
	}
	if len(hosts) == 0 {
		return nil, errors.Join(node.ErrCapacity, failures)
	}
	return hosts, nil
}
