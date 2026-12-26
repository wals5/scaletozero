package supervisor

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/wals5/scaletozero/internal/protocol"
)

func templateRequest(w *worker, id, path, body string) *httptest.ResponseRecorder {
	method := "POST"
	if path == "/status" {
		method = "GET"
	}
	req := httptest.NewRequest(method, path, strings.NewReader(body))
	req.RemoteAddr = "127.0.0.1:45234"
	req.Header.Set("Authorization", "Bearer "+w.cfg.Token)
	req.Header.Set(protocol.WorkerIDHeader, id)
	rec := httptest.NewRecorder()
	w.ServeHTTP(rec, req)
	return rec
}

func TestTemplateAdmissionGate(t *testing.T) {
	var ready atomic.Bool
	var work atomic.Int32
	w := setup(t, func(rw http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/ready":
			if !ready.Load() {
				rw.WriteHeader(503)
			}
		case "/work":
			work.Add(1)
			success(rw)
		default:
			t.Error("unexpected engine operation", r.URL.Path)
		}
	})
	const body = `{"id":"assigned"}`
	if got := templateRequest(w, "w1", "/bind", body); got.Code != 409 {
		t.Fatal("bound ordinary worker", got.Code)
	}
	w.cfg.Template = true
	status := func(id string) protocol.Status {
		t.Helper()
		got := templateRequest(w, id, "/status", "")
		var s protocol.Status
		if got.Code != 200 || json.Unmarshal(got.Body.Bytes(), &s) != nil || s.ID != id || s.Active == nil || *s.Active != 0 {
			t.Fatalf("unexpected status: %d %s", got.Code, got.Body)
		}
		if (got.Header().Get("Connection") == "close") != (id == "w1") {
			t.Fatalf("incorrect template connection policy: %v", got.Header())
		}
		return s
	}
	if s := status("w1"); s.Phase != protocol.Starting || !s.AdmissionBlocked {
		t.Fatal(s)
	}
	ready.Store(true)
	check(t, w, "/readyz", 503)
	for _, path := range []string{"/work", "/maintenance/reserve/id", "/maintenance/idle/id", "/maintenance/adjust/id", "/drain", "/terminate"} {
		check(t, w, path, 409)
	}
	if got := call(w, t.Context(), "/bind", body); got.Code != 409 {
		t.Fatal("accepted non-local binding", got.Code)
	}
	for _, bad := range []string{body + body, `{"id":"w1"}`, `{"id":"bad/id"}`, `{"id":"other","x":2}`} {
		if got := templateRequest(w, "w1", "/bind", bad); got.Code != 400 {
			t.Fatal(got.Code)
		}
	}
	if s := status("w1"); s.Phase != protocol.Ready || !s.AdmissionBlocked || s.Admissions != 0 || work.Load() != 0 {
		t.Fatal(s)
	}
	for _, step := range []struct {
		id, path, body string
		code           int
	}{
		{"other", "/bind", body, 409},
		{"w1", "/bind", body, 204},
		{"w1", "/bind", body, 204},
		{"w1", "/bind", `{"id":"different"}`, 409},
		{"w1", "/work", taskBody(), 409},
		{"w1", "/status", "", 409},
		{"assigned", "/maintenance/idle/id", "", 204},
		{"assigned", "/maintenance/release/id", "", 204},
		{"assigned", "/work", taskBody(), 200},
	} {
		if got := templateRequest(w, step.id, step.path, step.body); got.Code != step.code {
			t.Fatalf("%+v returned %d", step, got.Code)
		}
	}
	check(t, w, "/readyz", 200)
	if s := status("assigned"); s.Phase != protocol.Ready || s.AdmissionBlocked || s.Admissions != 1 || work.Load() != 1 {
		t.Fatal(s)
	}
}

func TestBindDuringReadinessProbe(t *testing.T) {
	started, release := make(chan struct{}), make(chan struct{})
	w := setup(t, func(http.ResponseWriter, *http.Request) { close(started); <-release })
	w.cfg.Template = true
	done := make(chan int, 1)
	go func() { done <- templateRequest(w, "w1", "/status", "").Code }()
	<-started
	got := templateRequest(w, "w1", "/bind", `{"id":"assigned"}`)
	close(release)
	if got.Code != 204 || <-done != 409 {
		t.Fatal("stale request crossed the identity change")
	}
}
