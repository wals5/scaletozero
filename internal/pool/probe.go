package pool

import (
	"context"
	"log/slog"
	"time"

	"github.com/wals5/scaletozero/internal/protocol"
)

// One outstanding request per worker. Only the event loop sets finished
// and consumes status, after receiving the probe on c.probed.
type statusProbe struct {
	cancel   context.CancelFunc
	uid      string
	finished bool
	status   protocol.Status
	err      error
}

func (w *worker) resetProbe() {
	if w.probe != nil {
		w.probe.cancel()
		w.probe = nil
	}
}

func (c *Controller) probeStatus(w *worker) {
	ctx, cancel := context.WithCancel(w.ctx)
	i := w.instance
	p := &statusProbe{cancel: cancel, uid: i.UID}
	w.probe = p
	c.wg.Add(1)
	go func() {
		defer c.wg.Done()
		p.status, p.err = c.client.Status(ctx, i)
		select {
		case c.probed <- p:
		case <-ctx.Done():
		}
	}()
}

// Coalesce nearby replies for slot packing. A slow peer keeps its own
// request alive and wakes Run when it finishes. Only the exact same
// runtime observation may consume a late result, once.
func (c *Controller) collectProbes(ctx context.Context, current map[string]*worker, pending int) {
	if pending > 0 {
		timer := time.NewTimer(batchWindow)
		defer timer.Stop()
	collect:
		for pending > 0 {
			select {
			case p := <-c.probed:
				if w := current[p.uid]; w != nil && w.probe == p {
					p.finished = true
					pending--
				}
			case <-timer.C:
				break collect
			case <-ctx.Done():
				return
			}
		}
	}
	for _, w := range current {
		p := w.probe
		if p == nil || !p.finished {
			continue
		}
		w.resetProbe()
		w.fresh = true
		if p.err != nil {
			if !w.unreachable {
				slog.Warn("status unavailable", "worker", w.instance.ID, "error", p.err)
			}
			w.unreachable = true
			w.status = protocol.Status{}
			continue
		}
		w.unreachable = false
		w.status = p.status
		if p.status.Phase == protocol.Draining || p.status.Phase == protocol.Terminating {
			w.draining = true
		}
	}
}
