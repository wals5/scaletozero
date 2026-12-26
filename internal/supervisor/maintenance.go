package supervisor

import (
	"strings"
	"time"

	"github.com/wals5/scaletozero/internal/protocol"
)

// A temporary reservation shares the admission lock with drain and work.
// This closes the window between a controller sample and a concurrent task.
// Its identifier survives migration in guest memory. A lost controller cannot
// block the worker indefinitely.
type reservation struct {
	id              string
	fenceAdmissions bool
	until           time.Time
}

func (g reservation) held() bool { return g.id != "" && time.Now().Before(g.until) }

func (w *worker) maintenance(path string) bool {
	op, id, ok := strings.Cut(strings.TrimPrefix(path, "/maintenance/"), "/")
	if !ok || !protocol.ValidID(id) {
		return false
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	if op == "release" {
		if w.hold.id != id {
			return false
		}
		w.hold = reservation{}
		return true
	}
	if w.unbound() || w.draining || w.unknown || w.stopping || w.hold.held() {
		return false
	}
	switch op {
	case "reserve": // Allow admissions during migration.
	case "idle":
		if w.active != 0 {
			return false
		}
	case "adjust":
		if w.active <= 0 {
			return false
		}
	default:
		return false
	}
	w.hold = reservation{id: id, fenceAdmissions: op != "reserve", until: time.Now().Add(5 * time.Minute)}
	return true
}
