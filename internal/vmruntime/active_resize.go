package vmruntime

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/wals5/scaletozero/internal/scaling/pressure"
	"github.com/wals5/scaletozero/internal/vm/qmp"
)

// Active resizing has a separate admission contract from manual resize.
// Existing requests may finish, but new ones cannot enter during adjustment.
func (r *Runtime) adjustActive(ctx context.Context, m *machine, c *qmp.Client, p pressure.Policy, base pressure.Sample, d pressure.Decision) (err error) {
	ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	release, err := r.worker.ReserveActive(ctx, m.instance)
	if err != nil {
		return err
	}
	defer func() {
		if releaseErr := release(); releaseErr != nil {
			err = errors.Join(err, fmt.Errorf("active reservation release not confirmed: %w", releaseErr))
		}
	}()
	observe := func(ctx context.Context) (pressure.Sample, error) {
		s, err := r.worker.Status(ctx, m.instance)
		if err != nil {
			return pressure.Sample{}, err
		}
		got, err := readPressure(ctx, m, c, s)
		if err != nil {
			return pressure.Sample{}, err
		}
		if !s.AdmissionBlocked || !got.Valid(p.Max) || got.Admissions != base.Admissions || got.Active != base.Active {
			return pressure.Sample{}, ErrConflict
		}
		return got, nil
	}
	fresh, err := observe(ctx)
	if err != nil {
		return err
	}
	if fresh.Size != base.Size || fresh.At.Sub(base.At) > min(5*time.Second, max(time.Second, 2*p.Interval)) {
		return fmt.Errorf("%w: stale resize proposal", ErrConflict)
	}
	if d.Action == pressure.ReduceMemory {
		return reclaimActive(ctx, base, fresh, d.Target.MemoryMiB, p.Max.MemoryMiB, observe, func(ctx context.Context, mb int64) error {
			return setMemory(ctx, c, mb)
		})
	}
	// A failed growth must never be rolled back to less memory. A later
	// observation will retry from measured capacity.
	if d.Action == pressure.GrowMemory {
		return setMemory(ctx, c, d.Target.MemoryMiB)
	}
	if d.Action == pressure.ReduceCPU && (fresh.DirectScans != base.DirectScans || fresh.OOMKills != base.OOMKills || fresh.AvailableMiB <= max(128, fresh.MemoryMiB/4)) {
		return ErrConflict
	}
	got, err := m.guest(ctx, d.Target.CPUs)
	if err == nil && got.CPUs == d.Target.CPUs {
		return nil
	}
	if err == nil {
		err = errors.New("unexpected online CPU count")
	}
	if d.Action == pressure.ReduceCPU {
		undo, stop := context.WithTimeout(context.Background(), 5*time.Second)
		defer stop()
		_, undoErr := m.guest(undo, base.CPUs)
		err = errors.Join(err, undoErr)
	}
	return err
}

// Account for allocations racing a shrink. Check before, after each bounded
// increment, and after a settling delay. On ambiguity restore the full budget
// independently of request cancellation before releasing the admission lock.
func reclaimActive(ctx context.Context, base, current pressure.Sample, target, ceiling int64,
	observe func(context.Context) (pressure.Sample, error), set func(context.Context, int64) error) (err error) {
	if current.Size != base.Size || target >= current.MemoryMiB || !pressure.SafeReclaim(base, current, target) {
		return fmt.Errorf("%w: inadequate reserve before reclaim", ErrConflict)
	}
	defer func() {
		if err != nil {
			undo, stop := context.WithTimeout(context.Background(), 10*time.Second)
			defer stop()
			err = errors.Join(err, set(undo, ceiling))
		}
	}()
	check := func(want int64) error {
		s, e := observe(ctx)
		if e != nil {
			return e
		}
		if s.MemoryMiB != want || !pressure.SafeReclaim(base, s, target) {
			return fmt.Errorf("%w: guest pressure changed during reclaim", ErrConflict)
		}
		return nil
	}
	for mb := base.MemoryMiB; mb > target; {
		mb = max(target, mb-16)
		step, stop := context.WithTimeout(ctx, 2*time.Second)
		err = set(step, mb)
		stop()
		if err != nil {
			return err
		}
		if err = check(mb); err != nil {
			return err
		}
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(150 * time.Millisecond):
	}
	return check(target)
}
