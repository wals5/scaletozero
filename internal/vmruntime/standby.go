package vmruntime

import (
	"context"
	"log/slog"
	"time"

	"github.com/wals5/scaletozero/internal/runtime"
)

var _ runtime.Standby = (*Runtime)(nil)

// Repeated restore failures request a normal drain and replacement. They
// must not use up job attempts or permanently pin a full pool at idle size.
const maxRestoreFailures = 3

// SetStandby reserves the operation before returning to the scheduler. Status
// probes continue during the transition to preserve continuous idle evidence.
// The admission fence stays up through restore, including failed attempts.
func (r *Runtime) SetStandby(ctx context.Context, i runtime.Instance, reduced bool) {
	target, op := r.config.IdleSize, "reclaim"
	if (reduced && target == (Size{})) || ctx.Err() != nil {
		return
	}
	if !reduced {
		target, op = Size{r.config.CPUs, r.config.MemoryMiB}, "restore"
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	m := r.vms[i.ID]
	if m == nil || (reduced && m.standby) || (!reduced && !m.standby && !m.reduced) || time.Now().Before(m.retryAt) {
		return
	}
	if _, err := r.beginLocked(i.ID, i.UID, op); err != nil {
		return
	}
	go func() {
		defer r.end(m)
		if _, err := r.resize(ctx, m, target, reduced); err != nil {
			if !reduced {
				r.mu.Lock()
				m.restoreFailures++
				m.retryAt = time.Now().Add(time.Second)
				r.mu.Unlock()
			}
			slog.Warn("automatic VM resize failed", "worker", i.ID, "operation", op, "error", err)
		}
	}()
}
