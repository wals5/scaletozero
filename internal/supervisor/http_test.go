package supervisor

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/wals5/scaletozero/internal/protocol"
)

var descriptor = protocol.Task{ID: "job", Attempt: "0123456789abcdef01234567", Input: "inputs/a", Output: protocol.OutputKey("job", "0123456789abcdef01234567")}

func taskBody() string {
	b, _ := json.Marshal(descriptor)
	return string(b)
}
func success(rw http.ResponseWriter) {
	_ = json.NewEncoder(rw).Encode(protocol.Result{Output: descriptor.Output, Bytes: 12})
}
func setup(t *testing.T, engine http.HandlerFunc) *worker {
	t.Helper()
	s := httptest.NewServer(engine)
	t.Cleanup(s.Close)
	c := Config{ID: "w1", Token: "test-only", Listen: "127.0.0.1:0", EngineAddr: s.Listener.Addr().String(), ReadyPath: "/ready", WorkPath: "/work", Slots: 1, ProbeTimeout: time.Second, WorkTimeout: 3 * time.Second, ShutdownTimeout: time.Second}
	if err := c.validate(); err != nil {
		t.Fatal(err)
	}
	w := newWorker(c)
	t.Cleanup(w.engine.CloseIdleConnections)
	return w
}

func call(w *worker, ctx context.Context, path, body string) *httptest.ResponseRecorder {
	method := "POST"
	if path == "/status" || path == "/metrics" || path == "/readyz" {
		method = "GET"
	}
	req := httptest.NewRequestWithContext(ctx, method, path, strings.NewReader(body))
	if path != "/readyz" {
		req.Header.Set("Authorization", "Bearer "+w.cfg.Token)
		req.Header.Set(protocol.WorkerIDHeader, w.cfg.ID)
	}
	r := httptest.NewRecorder()
	w.ServeHTTP(r, req)
	return r
}
func check(t *testing.T, w *worker, path string, code int) string {
	t.Helper()
	r := call(w, t.Context(), path, taskBody())
	if r.Code != code {
		t.Fatalf("%s got %d %s, want %d", path, r.Code, r.Body.String(), code)
	}
	return r.Body.String()
}

func TestAdmission(t *testing.T) {
	var ready atomic.Bool
	w := setup(t, func(rw http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "" || r.Header.Get(protocol.WorkerIDHeader) != "" {
			t.Error("leaked worker headers")
		}
		if !ready.Load() {
			rw.WriteHeader(503)
			return
		}
		if r.URL.Path == "/work" {
			var got protocol.Task
			if r.Method != "POST" || json.NewDecoder(r.Body).Decode(&got) != nil || got != descriptor {
				t.Error("wrong descriptor")
			}
			success(rw)
		}
	})
	for _, op := range []string{"GET /status", "GET /metrics", "POST /work", "POST /drain", "POST /terminate"} {
		method, path, _ := strings.Cut(op, " ")
		req := httptest.NewRequest(method, path, nil)
		for _, want := range []int{401, 409} {
			rec := httptest.NewRecorder()
			w.ServeHTTP(rec, req)
			if rec.Code != want {
				t.Fatalf("%s got %d, want %d", op, rec.Code, want)
			}
			req.Header.Set("Authorization", "Bearer "+w.cfg.Token)
			req.Header.Set(protocol.WorkerIDHeader, "old-id")
		}
	}
	check(t, w, "/readyz", 503)
	check(t, w, "/work", 503)
	ready.Store(true)
	check(t, w, "/readyz", 200)
	var s protocol.Status
	if json.Unmarshal([]byte(check(t, w, "/status", 200)), &s) != nil || s.ID != "w1" || s.Phase != protocol.Ready || s.Active == nil || *s.Active != 0 || s.Slots != 1 {
		t.Fatalf("bad status: %+v", s)
	}
	for body, want := range map[string]int{"{}": 400, taskBody() + "bad": 400, strings.Repeat("X", protocol.MaxBody+1): 413} {
		if got := call(w, t.Context(), "/work", body).Code; got != want {
			t.Fatalf("got %d, want %d", got, want)
		}
	}
	var result protocol.Result
	if json.Unmarshal([]byte(check(t, w, "/work", 200)), &result) != nil || result.Bytes != 12 || result.Output != descriptor.Output {
		t.Fatal("incorrect output")
	}
	check(t, w, "/terminate", 409)
	check(t, w, "/drain", 204)
	check(t, w, "/readyz", 503)
	check(t, w, "/work", 503)
	check(t, w, "/terminate", 202)
	if w.status(t.Context()).Phase != protocol.Terminating {
		t.Fatal("missing termination state")
	}
}

func TestDisconnectDuringWork(t *testing.T) {
	entered := make(chan struct{})
	release := make(chan struct{})
	w := setup(t, func(rw http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/work" {
			close(entered)
			select {
			case <-release:
				success(rw)
			case <-r.Context().Done():
				t.Error("engine canceled before completion")
			}
		}
	})
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan int, 1)
	go func() { done <- call(w, ctx, "/work", taskBody()).Code }()
	select {
	case <-entered:
	case <-time.After(2 * time.Second):
		t.Fatal("work never arrived")
	}
	cancel()
	check(t, w, "/work", 409)
	check(t, w, "/drain", 409)
	check(t, w, "/terminate", 409)
	if !strings.Contains(check(t, w, "/metrics", 200), "stz_worker_active 1\n") {
		t.Fatal("lost task")
	}
	close(release)
	if code := <-done; code != 200 {
		t.Fatalf("lost result: %d", code)
	}
	check(t, w, "/terminate", 409)
	check(t, w, "/drain", 204)
}

func TestDrainDuringReadiness(t *testing.T) {
	entered := make(chan struct{})
	release := make(chan struct{})
	w := setup(t, func(rw http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/work" {
			t.Error("accepted work after drain")
			return
		}
		close(entered)
		<-release
	})
	done := make(chan int, 1)
	go func() { done <- call(w, t.Context(), "/work", taskBody()).Code }()
	select {
	case <-entered:
	case <-time.After(2 * time.Second):
		t.Fatal("probe never arrived")
	}
	check(t, w, "/drain", 204)
	close(release)
	if code := <-done; code != 503 {
		t.Fatalf("accepted stale probe: %d", code)
	}
}

func TestEngineResponses(t *testing.T) {
	for _, tc := range []struct {
		reply int
		body  string
		want  int
	}{
		{400, "invalid", 400}, {429, "busy", 429}, {500, "error", 500}, {200, "bad", 502}, {200, `{"output":"wrong","bytes":1}`, 502},
		{200, `{"output":"` + descriptor.Output + `"}`, 502},
		{200, `{"output":"` + descriptor.Output + `","bytes":null}`, 502},
		{200, `{"output":"` + descriptor.Output + `","bytes":-1}`, 502},
		{200, `{"output":"` + descriptor.Output + `","bytes":0}`, 200},
		{200, strings.Repeat("X", protocol.MaxBody+1), 502}, {307, "redirect", 502},
	} {
		w := setup(t, func(rw http.ResponseWriter, r *http.Request) {
			switch r.URL.Path {
			case "/ready":
				return
			case "/work":
				rw.Header().Set("Location", "/forbidden")
				rw.WriteHeader(tc.reply)
				io.WriteString(rw, tc.body)
			default:
				t.Error("unexpected redirect")
			}
		})
		check(t, w, "/work", tc.want)
	}
}

func TestAsyncAcceptanceRequiresHook(t *testing.T) {
	for _, hook := range []string{"", "/fence"} {
		w := setup(t, func(rw http.ResponseWriter, r *http.Request) {
			switch r.URL.Path {
			case "/work":
				rw.WriteHeader(http.StatusAccepted)
				success(rw) // Even a valid result body cannot make a 202 terminal.
			case "/fence":
				io.WriteString(rw, `{"fenced":true,"active":0}`)
			}
		})
		w.cfg.DrainPath = hook
		check(t, w, "/work", 502)
		if s := w.status(t.Context()); s.Active != nil || s.Phase != protocol.Draining {
			t.Fatalf("async engine reported as idle: %+v", s)
		}
		check(t, w, "/readyz", 503)
		check(t, w, "/work", 503)
		check(t, w, "/terminate", 409)
		if hook == "" {
			check(t, w, "/drain", 409)
			check(t, w, "/terminate", 409)
		} else {
			check(t, w, "/drain", 204)
			check(t, w, "/terminate", 202)
		}
	}
}

func TestLostActivity(t *testing.T) {
	w := setup(t, func(rw http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/work" {
			rw.Header().Set("Content-Length", "10")
			io.WriteString(rw, "x")
		}
	})
	check(t, w, "/work", 502)
	s := w.status(t.Context())
	if s.Active != nil || s.Phase != protocol.Draining || s.Admissions != 1 {
		t.Fatalf("lost engine response reported as safe: %+v", s)
	}
	check(t, w, "/maintenance/adjust/unknown", 409)
	check(t, w, "/drain", 409)
	check(t, w, "/terminate", 409)
}

func TestHookMustConfirmAgain(t *testing.T) {
	const yes = `{"fenced":true,"active":0}`
	replies := []string{`{"fenced":true}`, `{"fenced":false,"active":0}`, `{"fenced":true,"active":1}`, yes, "bad", yes, yes}
	var i atomic.Int32
	w := setup(t, func(rw http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/fence" || r.Method != "POST" {
			t.Error("wrong hook")
		}
		io.WriteString(rw, replies[i.Add(1)-1])
	})
	w.cfg.DrainPath = "/fence"
	for range 3 {
		check(t, w, "/drain", 409)
	}
	check(t, w, "/drain", 204)
	check(t, w, "/terminate", 409)
	check(t, w, "/drain", 204)
	check(t, w, "/terminate", 202)
}

func TestMaintenanceFencesAndExpiry(t *testing.T) {
	w := setup(t, func(rw http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/work" {
			success(rw)
		}
	})
	check(t, w, "/maintenance/idle/op1", 204)
	check(t, w, "/work", 409)
	check(t, w, "/drain", 409)
	check(t, w, "/maintenance/release/stale", 409)
	check(t, w, "/maintenance/reserve/op2", 409)
	check(t, w, "/maintenance/release/op1", 204)
	check(t, w, "/maintenance/reserve/op2", 204)
	check(t, w, "/work", 200)
	check(t, w, "/drain", 409)
	w.hold.until = time.Now().Add(-time.Second)
	check(t, w, "/drain", 204)
	check(t, w, "/maintenance/idle/op3", 409)
}

func TestActiveAdjustment(t *testing.T) {
	entered := make(chan struct{}, 2)
	unblock, finish := context.WithCancel(t.Context())
	defer finish()
	var calls atomic.Int32
	w := setup(t, func(rw http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/work" {
			return
		}
		if calls.Add(1) <= 2 {
			entered <- struct{}{}
			<-unblock.Done()
		}
		success(rw)
	})
	w.cfg.Slots = 3 // Keep a spare slot so only the hold prevents admission.
	assertStatus := func(active int, admissions uint64, blocked bool) {
		t.Helper()
		var s protocol.Status
		if json.Unmarshal([]byte(check(t, w, "/status", 200)), &s) != nil ||
			s.Phase != protocol.Ready || s.Active == nil || *s.Active != active || s.Admissions != admissions || s.AdmissionBlocked != blocked {
			t.Fatalf("want active=%d admissions=%d, got %+v", active, admissions, s)
		}
	}
	assertStatus(0, 0, false)
	check(t, w, "/maintenance/adjust/empty", 409)
	done := make(chan int, 2)
	for range 2 {
		go func() { done <- call(w, t.Context(), "/work", taskBody()).Code }()
	}
	for range 2 {
		select {
		case <-entered:
		case <-time.After(2 * time.Second):
			t.Fatal("concurrent work never reached the engine")
		}
	}
	assertStatus(2, 2, false)
	check(t, w, "/maintenance/idle/empty", 409)
	check(t, w, "/maintenance/adjust/live", 204)
	check(t, w, "/maintenance/reserve/other", 409)
	check(t, w, "/maintenance/adjust/other", 409)
	check(t, w, "/maintenance/release/stale", 409)
	check(t, w, "/work", 409)
	check(t, w, "/drain", 409)
	assertStatus(2, 2, true)

	finish()
	for range 2 {
		if code := <-done; code != 200 {
			t.Fatalf("interrupted accepted work: %d", code)
		}
	}
	assertStatus(0, 2, true)
	check(t, w, "/work", 409)
	check(t, w, "/maintenance/idle/other", 409)
	check(t, w, "/drain", 409)
	check(t, w, "/maintenance/release/live", 204)
	check(t, w, "/maintenance/adjust/stale", 409)
	check(t, w, "/work", 200)
	assertStatus(0, 3, false)
	check(t, w, "/drain", 204)
}

func TestDrainDiscovery(t *testing.T) {
	for _, cfg := range []string{"", "/custom"} {
		var calls atomic.Int32
		w := setup(t, func(rw http.ResponseWriter, r *http.Request) {
			switch r.URL.Path {
			case "/ready":
				rw.Header().Set(protocol.DrainHeader, "/drain")
			case "/work":
				rw.WriteHeader(http.StatusAccepted)
			default:
				if r.URL.Path != cfg && !(cfg == "" && r.URL.Path == "/drain") {
					t.Error("wrong drain endpoint", r.URL.Path)
				}
				calls.Add(1)
				io.WriteString(rw, `{"fenced":true,"active":0}`)
			}
		})
		w.cfg.DrainPath = cfg
		check(t, w, "/work", 502)
		check(t, w, "/confirm-idle", 409)
		check(t, w, "/drain", 204)
		check(t, w, "/terminate", 202)
		if calls.Load() != 2 {
			t.Fatalf("expected two confirmed drains, got %d", calls.Load())
		}
	}
}

func TestNeverReadyDrain(t *testing.T) {
	for _, cfg := range []string{"", "/custom"} {
		w := setup(t, func(rw http.ResponseWriter, r *http.Request) {
			if r.Method != "GET" {
				t.Error("hook unavailable during failed startup")
			}
			rw.Header().Set(protocol.DrainHeader, "/drain")
			rw.WriteHeader(503)
		})
		w.cfg.DrainPath = cfg
		check(t, w, "/readyz", 503)
		check(t, w, "/drain", 204)
		check(t, w, "/terminate", 202)
	}
}

func TestJobIdleConfirmation(t *testing.T) {
	release, finish := context.WithCancel(t.Context())
	defer finish()
	entered := make(chan struct{})
	var calls atomic.Int32
	w := setup(t, func(rw http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/work" {
			return
		}
		if calls.Add(1) == 1 {
			close(entered)
			<-release.Done()
			success(rw)
			return
		}
		rw.WriteHeader(202)
	})
	w.cfg.Slots = 2
	check(t, w, "/confirm-idle", 409)
	done := make(chan int, 1)
	go func() { done <- call(w, t.Context(), "/work", taskBody()).Code }()
	select {
	case <-entered:
	case <-time.After(time.Second):
		t.Fatal("no active job")
	}
	check(t, w, "/work", 502)
	check(t, w, "/confirm-idle", 409)
	finish()
	if <-done != 200 {
		t.Fatal("interrupted active job")
	}
	check(t, w, "/drain", 409)
	check(t, w, "/confirm-idle", 204)
	check(t, w, "/confirm-idle", 204)
	check(t, w, "/work", 503)
	check(t, w, "/terminate", 409)
	check(t, w, "/drain", 204)
	check(t, w, "/terminate", 202)
	check(t, w, "/confirm-idle", 409)
}
