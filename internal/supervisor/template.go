package supervisor

import (
	"encoding/json"
	"io"
	"net/http"
	"net/netip"

	"github.com/wals5/scaletozero/internal/protocol"
)

// The configured boot ID remains immutable. Read the live ID under mu.
func (w *worker) unbound() bool {
	return w.cfg.Template && w.id == w.cfg.ID
}

// Only the guest agent, after setting the restored wall clock, may open
// admission. The boot identity can repeat this one operation after a lost ACK.
func (w *worker) bind(rw http.ResponseWriter, r *http.Request) {
	addr, err := netip.ParseAddrPort(r.RemoteAddr)
	if err != nil || !addr.Addr().IsLoopback() || !w.cfg.Template ||
		len(r.Header.Values(protocol.WorkerIDHeader)) != 1 || r.Header.Get(protocol.WorkerIDHeader) != w.cfg.ID {
		http.Error(rw, "not a local template", http.StatusConflict)
		return
	}
	var input struct {
		ID string `json:"id"`
	}
	dec := json.NewDecoder(http.MaxBytesReader(rw, r.Body, 4096))
	dec.DisallowUnknownFields()
	if dec.Decode(&input) != nil || dec.Decode(new(any)) != io.EOF || !protocol.ValidID(input.ID) || input.ID == w.cfg.ID {
		http.Error(rw, "invalid identity", http.StatusBadRequest)
		return
	}
	w.mu.Lock()
	if w.unbound() && !w.draining && !w.stopping {
		w.id = input.ID
	}
	ok := w.id == input.ID
	w.mu.Unlock()
	if !ok {
		http.Error(rw, "binding conflict", http.StatusConflict)
		return
	}
	rw.WriteHeader(http.StatusNoContent)
}
