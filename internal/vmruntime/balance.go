package vmruntime

import (
	"context"
	"log/slog"
	"time"
)

// At most one background move per pool. Observe pressure twice and let the
// nodes settle for a minute after every attempt, successful or otherwise.
func (r *Runtime) startBalance() {
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	r.stopBalance = func() { cancel(); <-done }
	go func() {
		defer close(done)
		timer := time.NewTimer(5 * time.Second)
		defer timer.Stop()
		var last move
		for {
			select {
			case <-ctx.Done():
				return
			case <-timer.C:
				next := r.planMove(ctx)
				if next.id != "" && next == last {
					r.relocate(ctx, next)
					next = move{}
					timer.Reset(time.Minute)
				} else {
					timer.Reset(5 * time.Second)
				}
				last = next
			}
		}
	}()
}

type move struct {
	id, uid, from, to string
}

// Automatic moves pause the pressure sampler. Only consider actively
// managed guests after it has verified the full RAM budget.
func (m *machine) canAutoMove() bool {
	return m.requests > 0 && !m.standby && !m.manualLowRAM && (m.auto == nil ||
		m.auto.stats.State == "watching" && m.auto.stats.MemoryMiB == m.spec.MemoryMiB)
}

// Leave idle workers to their normal drain deadlines. Do not probe nodes at
// zero. A lost report is never evidence of either pressure or spare capacity.
func (r *Runtime) planMove(ctx context.Context) move {
	r.mu.Lock()
	candidates := make(map[string]move)
	for _, m := range r.vms {
		i := m.current()
		if !m.canAutoMove() || i.Maintenance || i.Exited || i.Retire || i.Standby {
			continue
		}
		if old, ok := candidates[m.host]; !ok || old.id > i.ID {
			candidates[m.host] = move{id: i.ID, uid: i.UID, from: m.host}
		}
	}
	r.mu.Unlock()
	if len(candidates) == 0 {
		return move{}
	}
	reports := r.config.reports(ctx)
	for _, src := range reports {
		proposal, ok := candidates[src.name]
		if !ok || src.err != nil {
			continue
		}
		// Full reservations alone justify a move only if one whole slot
		// remains free at the destination after the move. Kernel pressure
		// takes priority even when only one slot is available elsewhere.
		watermark := max(256, r.config.MemoryMiB/6)
		low := src.AvailableMiB < watermark
		if !low && src.slots > 0 {
			continue
		}
		for _, dst := range reports {
			// Do not turn a borderline destination into the next low-memory
			// source. Leave a second watermark for migration overhead.
			if dst.name == src.name || dst.err != nil || dst.AvailableMiB < r.config.MemoryMiB+2*watermark {
				continue
			}
			if dst.slots >= 2 || low && dst.slots >= 1 {
				proposal.to = dst.name
				return proposal
			}
		}
	}
	return move{}
}

func (r *Runtime) relocate(ctx context.Context, plan move) {
	args := []any{"worker", plan.id, "source", plan.from, "target", plan.to}
	if err := r.migrate(ctx, plan); err != nil {
		slog.Warn("automatic VM migration deferred", append(args, "error", err)...)
	} else {
		slog.Info("automatic VM migration completed", args...)
	}
}
