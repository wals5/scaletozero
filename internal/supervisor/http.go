// Package supervisor manages one synchronous HTTP engine per worker.
package supervisor

import (
	"bytes"
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
	"sync"

	"github.com/wals5/scaletozero/internal/protocol"
)

type worker struct {
	cfg    Config
	engine *http.Client
	stop   chan struct{}
	// Gate admissions and drain with the same lock. Never hold it over I/O.
	mu                                   sync.Mutex
	id                                   string
	active                               int
	probed, everReady                    bool
	detectedDrain, confirmedIdle         bool
	admissions                           uint64
	unknown, draining, drained, stopping bool
	hook                                 sync.Mutex
	hold                                 reservation
}

func newWorker(cfg Config) *worker {
	return &worker{cfg: cfg, id: cfg.ID, stop: make(chan struct{}), engine: &http.Client{
		Transport:     &http.Transport{DisableCompression: true, MaxResponseHeaderBytes: protocol.MaxBody},
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}}
}

func (w *worker) ServeHTTP(rw http.ResponseWriter, r *http.Request) {
	if len(r.Header.Values(protocol.ServiceHeader)) > 0 {
		w.service(rw, r)
		return
	}
	op := r.Method + " " + r.URL.Path
	if op == "GET /readyz" {
		if s := w.status(r.Context()); s.Phase != protocol.Ready || (w.cfg.Template && s.ID == w.cfg.ID) {
			http.Error(rw, "not ready", http.StatusServiceUnavailable)
		}
		return
	}
	if len(r.Header.Values("Authorization")) != 1 ||
		subtle.ConstantTimeCompare([]byte(r.Header.Get("Authorization")), []byte("Bearer "+w.cfg.Token)) != 1 {
		http.Error(rw, "unauthorized", http.StatusUnauthorized)
		return
	}
	if op == "POST /bind" {
		w.bind(rw, r)
		return
	}
	w.mu.Lock()
	id, unbound := w.id, w.unbound()
	w.mu.Unlock()
	if len(r.Header.Values(protocol.WorkerIDHeader)) != 1 || r.Header.Get(protocol.WorkerIDHeader) != id {
		http.Error(rw, "worker identity mismatch", http.StatusConflict)
		return
	}
	if unbound && r.Method == "POST" {
		http.Error(rw, "template not activated", http.StatusConflict)
		return
	}
	if r.Method == "POST" && strings.HasPrefix(r.URL.Path, "/maintenance/") {
		if !w.maintenance(r.URL.Path) {
			http.Error(rw, "worker unavailable", http.StatusConflict)
			return
		}
		rw.WriteHeader(http.StatusNoContent)
		return
	}
	switch op {
	case "GET /status":
		if unbound {
			// Do not preserve the preparer's TCP session in the snapshot.
			rw.Header().Set("Connection", "close")
		}
		s := w.status(r.Context())
		if s.ID != id {
			http.Error(rw, "worker identity changed", http.StatusConflict)
			return
		}
		rw.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(rw).Encode(s)
	case "GET /metrics":
		w.metrics(rw)
	case "POST /work":
		if w.cfg.Service {
			http.Error(rw, "service workers cannot accept jobs", http.StatusConflict)
			return
		}
		w.work(rw, r)
	case "POST /confirm-idle":
		if !w.confirmIdle() {
			http.Error(rw, "worker cannot accept idle confirmation", http.StatusConflict)
			return
		}
		rw.WriteHeader(http.StatusNoContent)
	case "POST /drain", "POST /terminate":
		terminate := op == "POST /terminate"
		if !w.drain(r.Context(), terminate) {
			http.Error(rw, "drain not confirmed", http.StatusConflict)
		} else if terminate {
			rw.WriteHeader(http.StatusAccepted)
		} else {
			rw.WriteHeader(http.StatusNoContent)
		}
	default:
		http.NotFound(rw, r)
	}
}

func (w *worker) call(ctx context.Context, method, path string, body []byte) (int, []byte, error) {
	req, err := http.NewRequestWithContext(ctx, method, "http://"+w.cfg.EngineAddr+path, bytes.NewReader(body))
	if err != nil {
		return 0, nil, err
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := w.engine.Do(req)
	if err != nil {
		return 0, nil, err
	}
	defer resp.Body.Close()
	b, err := io.ReadAll(io.LimitReader(resp.Body, protocol.MaxBody+1))
	if len(b) > protocol.MaxBody {
		err = errors.New("engine response too large")
	}
	if method == "GET" && !w.cfg.Service && w.cfg.DrainPath == "" &&
		err == nil && resp.StatusCode == http.StatusOK && resp.Header.Get(protocol.DrainHeader) == "/drain" {
		// The standard job engine can advertise its optional drain hook.
		// Never infer support from a failed probe or a service response.
		w.mu.Lock()
		w.detectedDrain = true
		w.mu.Unlock()
	}
	return resp.StatusCode, b, err
}

func (w *worker) status(ctx context.Context) protocol.Status {
	w.mu.Lock()
	// A single-threaded service may not answer a probe during a query.
	// Keep reporting known activity for pressure sizing while all slots
	// are full, and probe again before a free slot can take new work.
	full := w.cfg.Service && w.active >= w.cfg.Slots
	probe := !w.draining && !full
	w.mu.Unlock()
	ready := full || probe && w.probe(ctx)
	w.mu.Lock()
	defer w.mu.Unlock()
	if probe {
		w.probed = true
		w.everReady = w.everReady || ready
	}
	s := protocol.Status{ID: w.id, Slots: w.cfg.Slots, Phase: protocol.Starting, Admissions: w.admissions, AdmissionBlocked: w.unbound() || (w.hold.fenceAdmissions && w.hold.held())}
	if !w.unknown {
		active := w.active
		s.Active = &active
	}
	switch {
	case w.stopping:
		s.Phase = protocol.Terminating
	case w.draining:
		s.Phase = protocol.Draining
	case ready:
		s.Phase = protocol.Ready
	}
	return s
}

func (w *worker) admit(rw http.ResponseWriter, r *http.Request) bool {
	if phase := w.status(r.Context()).Phase; phase != protocol.Ready {
		http.Error(rw, "worker not ready", http.StatusServiceUnavailable)
		return false
	}
	w.mu.Lock()
	if w.unbound() || w.draining || (w.hold.fenceAdmissions && w.hold.held()) || w.active >= w.cfg.Slots || r.Context().Err() != nil {
		w.mu.Unlock()
		http.Error(rw, "worker unavailable", http.StatusConflict)
		return false
	}
	w.active++
	w.admissions++
	w.mu.Unlock()
	return true
}

func (w *worker) complete(failed bool) {
	w.mu.Lock()
	w.active--
	if failed {
		// Retire after an indeterminate reply. Stateless services can be
		// discarded once all other exchanges finish. Jobs may still have
		// private work and need positive evidence before termination.
		w.draining = true
		w.unknown = !w.cfg.Service
	}
	w.mu.Unlock()
}

// confirmIdle is an explicit operator decision about a job whose completion
// could not be observed. It never reopens admission or bypasses a drain hook.
func (w *worker) confirmIdle() bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.cfg.Service || w.cfg.CommandAdapter || w.cfg.DrainPath != "" || w.detectedDrain ||
		!w.draining || w.stopping || w.active != 0 || (!w.unknown && !w.confirmedIdle) {
		return false
	}
	w.unknown = false
	w.confirmedIdle = true
	return true
}

func (w *worker) work(rw http.ResponseWriter, r *http.Request) {
	body, err := io.ReadAll(http.MaxBytesReader(rw, r.Body, protocol.MaxBody))
	if err != nil {
		http.Error(rw, "invalid or oversized task", http.StatusRequestEntityTooLarge)
		return
	}
	var t protocol.Task
	if json.Unmarshal(body, &t) != nil || !t.Valid() {
		http.Error(rw, "invalid task descriptor", http.StatusBadRequest)
		return
	}
	if !w.admit(rw, r) {
		return
	}
	// Once accepted, keep tracking the engine even if the dispatcher disconnects.
	ctx, cancel := context.WithTimeout(context.WithoutCancel(r.Context()), w.cfg.WorkTimeout)
	defer cancel()
	task, _ := json.Marshal(t)
	code, out, err := w.call(ctx, "POST", w.cfg.WorkPath, task)
	w.complete(err != nil || code == http.StatusAccepted)
	if err == nil && code >= 400 && code <= 599 {
		reason := protocol.FailureDetail(out)
		if reason == "" {
			reason = "engine rejected task"
		}
		http.Error(rw, reason, code)
		return
	}
	switch {
	case code == http.StatusAccepted:
		http.Error(rw, "asynchronous engine response requires a synchronous adapter", http.StatusBadGateway)
		return
	case errors.Is(err, context.DeadlineExceeded):
		http.Error(rw, "engine task timed out", http.StatusBadGateway)
		return
	case err != nil:
		http.Error(rw, "engine connection lost", http.StatusBadGateway)
		return
	}
	var reply protocol.WorkResponse
	if code != 200 || json.Unmarshal(out, &reply) != nil {
		http.Error(rw, "invalid engine response", http.StatusBadGateway)
		return
	}
	result, err := reply.Result(t)
	if err != nil {
		http.Error(rw, "invalid engine response", http.StatusBadGateway)
		return
	}
	rw.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(rw).Encode(result)
}

// Drain closes admission permanently. The hook must also fence any private
// engine queue. A terminate request always rechecks a previous successful drain.
func (w *worker) drain(ctx context.Context, terminate bool) bool {
	if !w.hook.TryLock() {
		return false
	}
	defer w.hook.Unlock()
	w.mu.Lock()
	if w.stopping || w.hold.held() || (terminate && !w.drained) {
		w.mu.Unlock()
		return false
	}
	w.draining = true
	w.drained = false
	path := w.cfg.DrainPath
	if path == "" && w.detectedDrain {
		path = "/drain"
	}
	// A failed startup may not have opened the engine socket yet.
	// No job could have entered a never-ready, never-used engine.
	if w.probed && !w.everReady && w.admissions == 0 && !w.unknown && w.active == 0 {
		path = ""
	}
	safe := w.active == 0 && (!w.unknown || path != "")
	w.mu.Unlock()
	if !safe {
		return false
	}
	if path != "" {
		ctx, cancel := context.WithTimeout(ctx, w.cfg.ProbeTimeout)
		defer cancel()
		code, b, err := w.call(ctx, "POST", path, []byte("{}"))
		var ack struct {
			Fenced bool
			Active *int
		}
		safe = err == nil && code == 200 && json.Unmarshal(b, &ack) == nil && ack.Fenced && ack.Active != nil && *ack.Active == 0
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	w.unknown = !safe
	w.drained = safe
	if safe && terminate {
		w.stopping = true
		close(w.stop)
	}
	return safe
}
