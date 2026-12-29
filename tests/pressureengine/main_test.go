package main

import (
	"bufio"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/wals5/scaletozero/internal/protocol"
)

func TestResize(t *testing.T) {
	var l load
	t.Cleanup(func() { _ = l.apply(target{}) })
	for _, goal := range []target{{CPU: 4, MemoryMiB: 3}, {CPU: 1, MemoryMiB: 1}, {CPU: 1, MemoryMiB: 2}, {}} {
		if err := l.apply(goal); err != nil {
			t.Fatal(err)
		}
		if l.workers != goal.CPU || len(l.blocks) != goal.MemoryMiB || (l.stop == nil) != (goal.CPU == 0) {
			t.Fatalf("incorrect load for %+v", goal)
		}
		for _, block := range l.blocks {
			for i := 0; i < len(block); i += os.Getpagesize() {
				if block[i] != 1 {
					t.Fatal("untouched page")
				}
			}
		}
	}
	for _, bad := range []target{{CPU: -1}, {MemoryMiB: -1}, {CPU: 65}, {MemoryMiB: 4097}} {
		if err := l.apply(bad); err == nil {
			t.Fatalf("accepted %+v", bad)
		}
	}
}

func task() protocol.Task {
	const attempt = "0123456789abcdef01234567"
	return protocol.Task{ID: "load", Attempt: attempt, Input: "inputs/test", Output: protocol.OutputKey("load", attempt)}
}

func work(ctx context.Context, h http.Handler) *httptest.ResponseRecorder {
	data, _ := json.Marshal(task())
	w := httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequestWithContext(ctx, "POST", "/work", strings.NewReader(string(data))))
	return w
}

func fixture(t *testing.T, handler http.HandlerFunc) http.Handler {
	t.Helper()
	srv := httptest.NewServer(handler)
	t.Cleanup(srv.Close)
	h, err := newHandler(srv.URL, 5*time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}
	return h
}

func TestApplyBeforeReporting(t *testing.T) {
	var polls, writes atomic.Int32
	steps := []struct {
		cpu, memory int
		reply       string
	}{
		{0, 0, `{"cpu":2,"memory_mib":3}`},
		{2, 3, ""},
		{2, 3, `{"cpu":0,"memory_mib":1}`},
		{0, 1, `{"done":true}`},
	}
	want := task()
	h := fixture(t, func(w http.ResponseWriter, r *http.Request) {
		switch r.Method + " " + r.URL.Path {
		case "GET /load":
			i := int(polls.Add(1)) - 1
			if i >= len(steps) {
				w.WriteHeader(400)
				return
			}
			step := steps[i]
			q := r.URL.Query()
			if q.Get("attempt") != want.Attempt || q.Get("cpu") != strconv.Itoa(step.cpu) || q.Get("memory_mib") != strconv.Itoa(step.memory) {
				t.Errorf("poll %d: %v", i, q)
			}
			if step.reply == "" {
				w.WriteHeader(503)
				return
			}
			_, _ = io.WriteString(w, step.reply)
		case "PUT /" + want.Output:
			data, err := io.ReadAll(r.Body)
			if writes.Add(1) != 1 || polls.Load() != int32(len(steps)) || r.Header.Get("If-None-Match") != "*" || err != nil || string(data) != want.Attempt+"\n" {
				t.Errorf("unexpected output %q (%v)", data, err)
			}
			w.WriteHeader(201)
		default:
			t.Errorf("unexpected request %v", r.URL)
			w.WriteHeader(400)
		}
	})
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	w := work(ctx, h)
	var got protocol.Result
	if w.Code != 200 || writes.Load() != 1 || json.Unmarshal(w.Body.Bytes(), &got) != nil || got.Output != want.Output || got.Bytes != 25 {
		t.Fatalf("work returned %d: %s", w.Code, w.Body)
	}
}

func TestCancelAndReadiness(t *testing.T) {
	active := make(chan struct{})
	h := fixture(t, func(w http.ResponseWriter, r *http.Request) {
		if r.Method != "GET" {
			t.Error("unexpected PUT")
			w.WriteHeader(400)
			return
		}
		if r.URL.Query().Get("cpu") == "0" {
			_, _ = io.WriteString(w, `{"cpu":2,"memory_mib":1}`)
			return
		}
		close(active)
		<-r.Context().Done()
	})
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	done := make(chan int, 1)
	go func() { done <- work(ctx, h).Code }()
	select {
	case <-active:
	case <-ctx.Done():
		t.Fatal("load was never applied")
	}
	w := httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest("GET", "/ready", nil))
	if w.Code != 200 || work(ctx, h).Code != 409 {
		t.Fatal("readiness or admission failed")
	}
	cancel()
	select {
	case status := <-done:
		if status != 502 {
			t.Fatal(status)
		}
	case <-time.After(time.Second):
		t.Fatal("canceled work still running")
	}
}

func TestRejectedOutputAndInvalidInputs(t *testing.T) {
	for _, invalid := range []string{"", "file:///tmp", "http://user@localhost", "http://localhost/path"} {
		if _, err := newHandler(invalid, time.Second); err == nil {
			t.Errorf("accepted %q", invalid)
		}
	}
	h := fixture(t, func(w http.ResponseWriter, r *http.Request) {
		if r.Method == "GET" {
			_, _ = io.WriteString(w, `{"done":true}`)
			return
		}
		w.WriteHeader(412)
	})
	w := httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest("POST", "/work", strings.NewReader("{}")))
	if w.Code != 400 || work(t.Context(), h).Code != 502 {
		t.Fatal("expected invalid task and failed PUT")
	}
}

func TestQueryMarksEachInvocationOnce(t *testing.T) {
	var starts, polls atomic.Int32
	h := fixture(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("attempt") != "clone-a" {
			t.Error("lost client identity", r.URL)
		}
		switch r.Method + " " + r.URL.Path {
		case "POST /start":
			starts.Add(1)
			w.WriteHeader(http.StatusNoContent)
		case "GET /load":
			json.NewEncoder(w).Encode(target{Done: polls.Add(1)%2 == 0})
		default:
			http.NotFound(w, r)
		}
	})
	// Replay the very same request. Two polls per invocation must produce
	// two start records, even with identical client IDs.
	for range 2 {
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest("GET", "/query?attempt=clone-a", nil))
		if w.Code != http.StatusOK || w.Body.String() != "clone-a\nclone-a\n" {
			t.Errorf("unexpected response %d %q", w.Code, w.Body)
		}
	}
	if starts.Load() != 2 || polls.Load() != 4 {
		t.Fatalf("starts=%d polls=%d", starts.Load(), polls.Load())
	}
}

func TestStreamRequiresRecordedStart(t *testing.T) {
	h := fixture(t, func(w http.ResponseWriter, r *http.Request) {
		if r.Method == "GET" {
			t.Error("started polling before recording an invocation")
			json.NewEncoder(w).Encode(target{Done: true})
			return
		}
		w.WriteHeader(http.StatusConflict)
	})
	for _, path := range []string{"/query", "/ticks"} {
		for suffix, want := range map[string]int{"": 400, "?attempt=duplicate": 502} {
			w := httptest.NewRecorder()
			h.ServeHTTP(w, httptest.NewRequest("GET", path+suffix, nil))
			if w.Code != want {
				t.Errorf("GET %s%s: got %d, want %d", path, suffix, w.Code, want)
			}
		}
	}
}

func TestTicks(t *testing.T) {
	var finish atomic.Bool
	var starts atomic.Int32
	var attempt atomic.Value
	h := fixture(t, func(w http.ResponseWriter, r *http.Request) {
		if r.Method == "POST" && r.URL.Path == "/start" {
			starts.Add(1)
			w.WriteHeader(http.StatusNoContent)
			return
		}
		attempt.Store(r.URL.Query().Get("attempt"))
		json.NewEncoder(w).Encode(target{Done: finish.Load()})
	})
	srv := httptest.NewServer(h)
	defer srv.Close()
	defer finish.Store(true)
	client := &http.Client{Timeout: 3 * time.Second}
	resp, err := client.Get(srv.URL + "/ticks?attempt=heartbeat")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	lines := bufio.NewScanner(resp.Body)
	for n := 0; ; n++ {
		if n == 3 {
			finish.Store(true)
		}
		if !lines.Scan() {
			t.Fatal("missing final heartbeat count", lines.Err())
		}
		if n >= 3 && lines.Text() == "end "+strconv.Itoa(n) {
			break
		}
		if lines.Text() != strconv.Itoa(n) {
			t.Fatalf("expected heartbeat %d, got %q", n, lines.Text())
		}
	}
	if id := resp.Header.Get("X-Stream-ID"); id != "heartbeat" || starts.Load() != 1 || attempt.Load() != id || lines.Scan() || lines.Err() != nil {
		t.Fatal("invalid stream", id, attempt.Load(), lines.Err())
	}
}
