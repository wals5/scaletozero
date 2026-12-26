package guest

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"math"
	"net/http"
	"syscall"
	"time"

	"github.com/wals5/scaletozero/internal/protocol"
)

type template struct {
	id, endpoint string
	setClock     func(int64) error
	pending      string
}

func setClock(ns int64) error {
	tv := syscall.NsecToTimeval(ns)
	return syscall.Settimeofday(&tv)
}

func (a *agent) activate(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", "POST")
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	t := a.template
	if t == nil || len(r.Header.Values(protocol.WorkerIDHeader)) != 1 || r.Header.Get(protocol.WorkerIDHeader) != t.id {
		http.Error(w, "template identity mismatch", http.StatusConflict)
		return
	}
	var input Activation
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, 4096))
	dec.DisallowUnknownFields()
	if dec.Decode(&input) != nil || dec.Decode(new(any)) != io.EOF || !protocol.ValidID(input.ID) ||
		input.ID == t.id || input.UnixNano <= 0 || input.UnixNano > math.MaxInt64-999 {
		http.Error(w, "invalid activation", http.StatusBadRequest)
		return
	}
	a.identity.Lock()
	defer a.identity.Unlock()
	if t.pending != "" && t.pending != input.ID {
		http.Error(w, "template already assigned", http.StatusConflict)
		return
	}
	if a.id == input.ID {
		w.WriteHeader(http.StatusNoContent)
		return
	}
	// A snapshot restores a stale wall clock. Set it before opening the
	// admission gate. If the reply is lost, retry binding the same ID
	// without rewinding the clock of a potentially active engine.
	if t.pending == "" {
		if err := t.setClock(input.UnixNano); err != nil {
			http.Error(w, "clock update failed", http.StatusServiceUnavailable)
			return
		}
		t.pending = input.ID
	}
	if err := t.bind(r.Context(), a.token); err != nil {
		http.Error(w, "binding not confirmed", http.StatusServiceUnavailable)
		return
	}
	a.id = input.ID
	w.WriteHeader(http.StatusNoContent)
}

// PID 1 contacts only the local supervisor. Engine arguments and environment
// do not change when a template is assigned.
func (t *template) bind(ctx context.Context, token string) error {
	body, _ := json.Marshal(map[string]string{"id": t.pending})
	req, err := http.NewRequestWithContext(ctx, "POST", t.endpoint, bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set(protocol.WorkerIDHeader, t.id)
	req.Header.Set("Content-Type", "application/json")
	client := http.Client{Transport: &http.Transport{DisableKeepAlives: true}, Timeout: 3 * time.Second,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusNoContent {
		return errors.New("supervisor did not accept identity")
	}
	return nil
}
