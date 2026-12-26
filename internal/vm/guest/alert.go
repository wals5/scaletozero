package guest

import (
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"time"
)

// A controller holds one request open while a busy VM has less than its
// reserved memory. Reading meminfo locally avoids a full network/QMP sample
// every 200 ms. The reply is just a hint to recheck pressure immediately.
func (a *agent) memoryAlert(w http.ResponseWriter, r *http.Request) {
	threshold, err := strconv.ParseInt(r.URL.Query().Get("below_mib"), 10, 32)
	if err != nil || threshold < 1 || threshold > 1<<20 {
		http.Error(w, "invalid memory watermark", http.StatusBadRequest)
		return
	}
	tick := time.NewTicker(200 * time.Millisecond)
	defer tick.Stop()
	deadline := time.NewTimer(time.Minute)
	defer deadline.Stop()
	for {
		select {
		case <-r.Context().Done():
			return
		case <-deadline.C:
			w.WriteHeader(http.StatusNoContent)
			return
		case <-tick.C:
			data, err := os.ReadFile(filepath.Join(a.procDir, "meminfo"))
			available, ok := memoryMiB(string(data), "MemAvailable:")
			if err != nil || !ok {
				http.Error(w, "memory counters unavailable", http.StatusServiceUnavailable)
				return
			}
			if available <= threshold {
				w.WriteHeader(http.StatusOK)
				return
			}
		}
	}
}
