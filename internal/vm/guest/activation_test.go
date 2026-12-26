package guest

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/wals5/scaletozero/internal/protocol"
)

func templateAgent(t *testing.T, clock func(int64) error, bind http.HandlerFunc) *agent {
	t.Helper()
	f := fixture(t)
	a := NewHandler(Config{ID: f.id, Token: f.token, Template: true}).(*agent)
	a.cpuDir, a.procDir = f.cpuDir, f.procDir
	s := httptest.NewServer(bind)
	t.Cleanup(s.Close)
	a.template.endpoint = s.URL + "/bind"
	a.template.setClock = clock
	return a
}

func agentCode(a *agent, method, path, id, body string) int {
	req := httptest.NewRequest(method, path, strings.NewReader(body))
	req.Header.Set("Authorization", "Bearer test-token")
	req.Header.Set(protocol.WorkerIDHeader, id)
	rw := httptest.NewRecorder()
	a.ServeHTTP(rw, req)
	return rw.Code
}

func TestActivateTemplate(t *testing.T) {
	const body = `{"id":"worker-1","unix_nano":1734598706123456789}`
	var clock atomic.Int64
	var attempts atomic.Int32
	a := templateAgent(t, func(ns int64) error {
		if !clock.CompareAndSwap(0, ns) {
			t.Error("wall clock reset during retry")
		}
		return nil
	}, func(w http.ResponseWriter, r *http.Request) {
		var in struct{ ID string }
		if clock.Load() != 1734598706123456789 || r.Method != "POST" || r.URL.Path != "/bind" ||
			r.Header.Get("Authorization") != "Bearer test-token" || r.Header.Get(protocol.WorkerIDHeader) != "guest" ||
			json.NewDecoder(r.Body).Decode(&in) != nil || in.ID != "worker-1" {
			t.Error("incorrect binding or clock ordering")
		}
		if attempts.Add(1) == 1 {
			w.WriteHeader(503)
			return
		}
		w.WriteHeader(204)
	})
	for _, step := range []struct {
		method, path, id, body string
		code                   int
	}{
		{"GET", "/resources", "guest", "", 200},
		{"PUT", "/resources", "guest", `{"cpus":1}`, 409},
		{"POST", "/activate", "guest", body, 503},
		{"GET", "/resources", "guest", "", 409},
		{"POST", "/activate", "guest", `{"id":"other","unix_nano":1000}`, 409},
		{"POST", "/activate", "guest", body, 204},
		{"POST", "/activate", "guest", `{"id":"worker-1","unix_nano":1000}`, 204},
		{"POST", "/activate", "guest", `{"id":"other","unix_nano":1000}`, 409},
		{"POST", "/activate", "worker-1", body, 409},
		{"GET", "/resources", "guest", "", 409},
		{"GET", "/resources", "worker-1", "", 200},
		{"PUT", "/resources", "worker-1", `{"cpus":1}`, 200},
	} {
		if got := agentCode(a, step.method, step.path, step.id, step.body); got != step.code {
			t.Fatalf("%+v returned %d", step, got)
		}
	}
	if attempts.Load() != 2 {
		t.Fatal("unexpected bind count", attempts.Load())
	}
}

func TestRejectActivation(t *testing.T) {
	const body = `{"id":"worker","unix_nano":1734598706123456789}`
	if got := agentCode(fixture(t), "POST", "/activate", "guest", body); got != 409 {
		t.Fatal("ordinary guest accepted activation:", got)
	}
	var clocks int
	a := templateAgent(t, func(int64) error { clocks++; return errors.New("clock unavailable") }, func(w http.ResponseWriter, r *http.Request) {
		t.Error("bound despite clock failure")
		w.WriteHeader(204)
	})
	for _, bad := range []string{"", body + body, strings.Repeat(" ", 4200) + body,
		`{"id":"guest","unix_nano":100}`, `{"id":"bad/id","unix_nano":100}`, `{"id":"new"}`,
		`{"id":"new","unix_nano":-1}`, `{"id":"new","unix_nano":9223372036854775807}`, `{"id":"new","unix_nano":100,"extra":1}`} {
		if got := agentCode(a, "POST", "/activate", "guest", bad); got != 400 {
			t.Fatalf("invalid body returned %d", got)
		}
	}
	if got := agentCode(a, "GET", "/activate", "guest", ""); got != 405 {
		t.Fatal(got)
	}
	if got := agentCode(a, "POST", "/activate", "other", body); got != 409 {
		t.Fatal(got)
	}
	if got := agentCode(a, "POST", "/activate", "guest", body); got != 503 || clocks != 1 {
		t.Fatalf("clock failure returned %d, calls %d", got, clocks)
	}
	if got := agentCode(a, "GET", "/resources", "guest", ""); got != 200 {
		t.Fatal("resource ID changed after failed clock update")
	}
}

func TestConcurrentActivation(t *testing.T) {
	var clocks, bindings atomic.Int32
	a := templateAgent(t, func(int64) error { clocks.Add(1); return nil }, func(w http.ResponseWriter, r *http.Request) {
		bindings.Add(1)
		w.WriteHeader(204)
	})
	var wg sync.WaitGroup
	var results [20]int
	for i := range results {
		wg.Add(1)
		go func() {
			defer wg.Done()
			body := fmt.Sprintf(`{"id":"worker-%d","unix_nano":1734598706123456789}`, i%2)
			results[i] = agentCode(a, "POST", "/activate", "guest", body)
		}()
	}
	wg.Wait()
	if clocks.Load() != 1 || bindings.Load() != 1 {
		t.Fatalf("clocks=%d binds=%d", clocks.Load(), bindings.Load())
	}
	for i, got := range results {
		want := 409
		if a.id == fmt.Sprintf("worker-%d", i%2) {
			want = 204
		}
		if got != want {
			t.Fatalf("request %d, assigned %s: got %d want %d", i, a.id, got, want)
		}
	}
}
