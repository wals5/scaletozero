package supervisor

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/wals5/scaletozero/internal/endpoint"
	"github.com/wals5/scaletozero/internal/protocol"
	"github.com/wals5/scaletozero/internal/proxy"
)

type testProvider struct {
	url    string
	leases atomic.Int32
}

func (p *testProvider) Acquire(context.Context) (*endpoint.Lease, error) {
	p.leases.Add(1)
	return &endpoint.Lease{ID: "w1", URL: p.url, OnRelease: func() { p.leases.Add(-1) }}, nil
}

// Use real HTTP connections for both controller -> compute_ctl and
// compute_ctl -> engine. Control requests bypass the public handler.
func testService(t *testing.T, engine http.HandlerFunc) (*worker, *testProvider, http.Handler) {
	t.Helper()
	w := setup(t, func(rw http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/ready" {
			rw.Header().Set(protocol.DrainHeader, "/drain")
			return
		}
		if r.Header.Get(protocol.WorkerIDHeader) != "" || r.Header.Get(protocol.ServiceHeader) != "" {
			t.Error("control headers reached engine")
		}
		engine(rw, r)
	})
	w.cfg.Service = true
	ctl := httptest.NewServer(w)
	t.Cleanup(ctl.Close)
	p := &testProvider{url: ctl.URL}
	return w, p, proxy.New(p, w.cfg.Token, 10*time.Second)
}

func TestServiceWireAndReservedPaths(t *testing.T) {
	content := strings.Repeat("abc\x00\xff", protocol.MaxBody)
	var calls atomic.Int32
	w, p, front := testService(t, func(rw http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		data, err := io.ReadAll(r.Body)
		if err != nil || string(data) != content || r.Method != "POST" || r.Host != "compute.example:8080" ||
			r.Header.Get("Authorization") != "Bearer customer" || r.URL.RawQuery != "x=1&x=2;b&y=+" {
			t.Error("request changed", err, len(data), r.URL, r.Header, r.Host)
		}
		rw.Header().Set("X-Url", r.RequestURI)
		rw.WriteHeader(422)
		_, _ = rw.Write(data)
	})
	for _, path := range []string{"/a%2Fb", "/work", "/status", "/readyz", "/bind", "/drain", "/terminate", "/maintenance/idle/x", "/confirm-idle"} {
		target := path + "?x=1&x=2;b&y=+"
		req := httptest.NewRequestWithContext(t.Context(), "POST", target, strings.NewReader(content))
		req.Host = "compute.example:8080"
		req.Header.Set("Authorization", "Bearer customer")
		req.Header.Set(protocol.WorkerIDHeader, "application")
		req.Header.Set(protocol.ServiceHeader, "ignored")
		rec := httptest.NewRecorder()
		front.ServeHTTP(rec, req)
		if rec.Code != 422 || rec.Header().Get("X-Url") != target || rec.Body.String() != content || p.leases.Load() != 0 {
			t.Fatalf("target=%s status=%d path=%q body size=%d", target, rec.Code, rec.Header().Get("X-Url"), rec.Body.Len())
		}
	}
	if s := w.status(t.Context()); s.Phase != protocol.Ready || s.Admissions != uint64(calls.Load()) || *s.Active != 0 {
		t.Fatal(s)
	}
	check(t, w, "/work", 409)
	check(t, w, "/confirm-idle", 409)
	check(t, w, "/drain", 204) // service readiness never opts into the job hook
	check(t, w, "/terminate", 202)
}

func TestServiceStreamingDisconnect(t *testing.T) {
	release, finish := context.WithCancel(t.Context())
	w, p, front := testService(t, func(rw http.ResponseWriter, r *http.Request) {
		rw.Header().Set("Content-Type", "text/event-stream")
		fmt.Fprint(rw, "first\n")
		rw.(http.Flusher).Flush()
		select {
		case <-release.Done():
			fmt.Fprint(rw, strings.Repeat("end", 1<<15))
		case <-r.Context().Done():
			t.Error("worker abandoned an accepted request")
		}
	})
	srv := httptest.NewServer(front)
	defer srv.Close()
	defer finish()
	client := &http.Client{Timeout: 2 * time.Second}
	res, err := client.Get(srv.URL + "/stream")
	if err != nil {
		t.Fatal(err)
	}
	data := make([]byte, 6)
	if _, err = io.ReadFull(res.Body, data); err != nil || string(data) != "first\n" {
		t.Fatalf("not streaming %q %v", data, err)
	}
	if p.leases.Load() != 1 {
		t.Fatal("lease released before last byte")
	}
	rec := httptest.NewRecorder()
	front.ServeHTTP(rec, httptest.NewRequest("GET", "/query", nil))
	if rec.Code != 409 {
		t.Fatal("slot double-booked", rec.Code)
	}
	res.Body.Close()
	until := time.Now().Add(time.Second)
	for p.leases.Load() != 0 && time.Now().Before(until) {
		time.Sleep(time.Millisecond)
	}
	if s := w.status(t.Context()); p.leases.Load() != 0 || *s.Active != 1 || s.Admissions != 1 {
		t.Fatal("invalid activity after disconnect", s)
	}
	check(t, w, "/maintenance/idle/op", 409)
	check(t, w, "/drain", 409)
	check(t, w, "/terminate", 409)
	finish()
	until = time.Now().Add(time.Second)
	for *w.status(t.Context()).Active != 0 && time.Now().Before(until) {
		time.Sleep(time.Millisecond)
	}
	check(t, w, "/drain", 204)
	check(t, w, "/terminate", 202)
}

func TestServiceFailuresRetireWithoutReplay(t *testing.T) {
	for _, tc := range []struct {
		path string
		code int
	}{
		{"/async", 502}, {"/timeout", 504}, {"/disconnect", 502},
	} {
		t.Run(tc.path[1:], func(t *testing.T) {
			var calls atomic.Int32
			w, p, front := testService(t, func(rw http.ResponseWriter, r *http.Request) {
				calls.Add(1)
				switch r.URL.Path {
				case "/async":
					rw.WriteHeader(http.StatusAccepted)
				case "/timeout":
					<-r.Context().Done()
				case "/disconnect":
					panic(http.ErrAbortHandler)
				}
			})
			w.cfg.WorkTimeout = 200 * time.Millisecond
			req := httptest.NewRequest("POST", tc.path, nil)
			req.Header.Set("Idempotency-Key", "one")
			rec := httptest.NewRecorder()
			front.ServeHTTP(rec, req)
			if rec.Code != tc.code || calls.Load() != 1 || p.leases.Load() != 0 {
				t.Fatalf("status=%d calls=%d leases=%d", rec.Code, calls.Load(), p.leases.Load())
			}
			if s := w.status(t.Context()); s.Phase != protocol.Draining || s.Active == nil || *s.Active != 0 {
				t.Fatal("failed service not retired", s)
			}
			check(t, w, "/confirm-idle", 409)
			check(t, w, "/drain", 204)
			check(t, w, "/terminate", 202)
		})
	}
}

func TestServiceAdmission(t *testing.T) {
	w, _, _ := testService(t, func(http.ResponseWriter, *http.Request) { t.Error("unadmitted request reached engine") })
	request := func(id, token string, code int) {
		req := httptest.NewRequest("GET", "/query", nil)
		req.Header.Set(protocol.WorkerIDHeader, id)
		req.Header.Set(protocol.ServiceHeader, token)
		rec := httptest.NewRecorder()
		w.ServeHTTP(rec, req)
		if rec.Code != code {
			t.Fatalf("got %d want %d", rec.Code, code)
		}
	}
	request(w.id, "wrong", 403)
	request("wrong", w.cfg.Token, 409)
	check(t, w, "/maintenance/idle/op", 204)
	request(w.id, w.cfg.Token, 409)
	check(t, w, "/maintenance/release/op", 204)
	w.cfg.Template = true
	request(w.id, w.cfg.Token, 409)
}

func TestServiceReadiness(t *testing.T) {
	w := setup(t, func(rw http.ResponseWriter, r *http.Request) { rw.WriteHeader(503) })
	w.cfg.Service = true
	check(t, w, "/readyz", 503)
	w.cfg.Probe = "tcp"
	check(t, w, "/readyz", 200)
	addr := w.cfg.EngineAddr
	w.cfg.EngineAddr = "127.0.0.1:0"
	check(t, w, "/readyz", 503)

	w.cfg.Probe = "exec"
	w.cfg.EngineAddr = addr
	t.Setenv(protocol.TokenEnv, "test")
	w.cfg.ProbeExec = expand([]string{"/bin/sh", "-c", `test "$STZ_ENGINE_ADDR" = "{host}:{port}" && test -z "$STZ_WORKER_TOKEN"`}, w.cfg.EngineAddr)
	check(t, w, "/readyz", 200)
	w.cfg.ProbeExec = []string{"false"}
	check(t, w, "/readyz", 503)
	w.cfg.ProbeExec = []string{"sleep", "1"}
	w.cfg.ProbeTimeout = 20 * time.Millisecond
	check(t, w, "/readyz", 503)
	w.cfg.ProbeExec = []string{"one"}
	w.cfg.Probe = "http"
	if w.cfg.validate() == nil {
		t.Error("exec arguments ignored")
	}
	w.cfg.ProbeExec = nil
	w.cfg.DrainPath = "/drain"
	if w.cfg.validate() == nil {
		t.Error("service accepted job hook")
	}
	w.cfg.Service = false
	if w.cfg.validate() == nil {
		t.Error("job accepted service probe")
	}
}
