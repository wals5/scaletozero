package supervisor

import (
	"fmt"
	"net/http"
	"os"
	"strconv"
	"strings"
)

// Omit missing measurements. A missing activity sample is different from zero.
func (w *worker) metrics(rw http.ResponseWriter) {
	rw.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
	w.mu.Lock()
	active, unknown, draining := w.active, w.unknown, w.draining
	w.mu.Unlock()
	fmt.Fprintf(rw, "stz_worker_slots %d\n", w.cfg.Slots)
	if !unknown {
		fmt.Fprintf(rw, "stz_worker_active %d\n", active)
	}
	for name, b := range map[string]bool{"activity_known": !unknown, "draining": draining} {
		value := 0
		if b {
			value = 1
		}
		fmt.Fprintf(rw, "stz_worker_%s %d\n", name, value)
	}

	// Only publish the root cgroup's counters in a private v2 cgroup namespace.
	cg, _ := os.ReadFile("/proc/self/cgroup")
	if strings.TrimSpace(string(cg)) != "0::/" {
		return
	}
	if data, err := os.ReadFile("/sys/fs/cgroup/memory.current"); err == nil {
		if n, err := strconv.ParseUint(strings.TrimSpace(string(data)), 10, 64); err == nil {
			fmt.Fprintf(rw, "stz_cgroup_memory_bytes %d\n", n)
		}
	}
	data, _ := os.ReadFile("/sys/fs/cgroup/cpu.stat")
	for _, line := range strings.Split(string(data), "\n") {
		f := strings.Fields(line)
		if len(f) != 2 || (f[0] != "usage_usec" && f[0] != "throttled_usec") {
			continue
		}
		if n, err := strconv.ParseUint(f[1], 10, 64); err == nil {
			fmt.Fprintf(rw, "stz_cgroup_cpu_%s_total %d\n", f[0], n)
		}
	}
}
