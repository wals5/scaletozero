package workerclient

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/wals5/scaletozero/internal/protocol"
	"github.com/wals5/scaletozero/internal/runtime"
)

func TestClient(t *testing.T) {
	task := protocol.Task{ID: "job", Attempt: protocol.NewID(), Input: "inputs/a"}
	task.Output = protocol.OutputKey(task.ID, task.Attempt)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer secret" || r.Header.Get(protocol.WorkerIDHeader) != "abc" {
			t.Error("missing authentication")
		}
		switch r.Method + " " + r.URL.Path {
		case "GET /status":
			fmt.Fprint(w, `{"id":"abc","phase":"Ready","slots":1,"active":0,"admissions":9}`)
		case "POST /work":
			var got protocol.Task
			if json.NewDecoder(r.Body).Decode(&got) != nil || got != task {
				t.Errorf("task: %+v", got)
			}
			json.NewEncoder(w).Encode(protocol.Result{Output: task.Output, Bytes: 10})
		case "POST /drain":
			w.WriteHeader(204)
		case "POST /terminate":
			w.WriteHeader(202)
		default:
			t.Errorf("unexpected call %s", r.URL.Path)
		}
	}))
	defer server.Close()
	i := runtime.Instance{ID: "abc", URL: server.URL}
	c := New("secret", time.Second)
	ctx := t.Context()
	if s, err := c.Status(ctx, i); err != nil || s.Active == nil || *s.Active != 0 || s.Admissions != 9 {
		t.Fatal(s, err)
	}
	if r, err := c.Work(ctx, i, task); err != nil || r.Bytes != 10 {
		t.Fatal(r, err)
	}
	if err := c.Drain(ctx, i); err != nil {
		t.Fatal(err)
	}
	if err := c.Terminate(ctx, i); err != nil {
		t.Fatal(err)
	}
}

func TestEmptyOutput(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprint(w, `{"output":"results/expected","bytes":0}`)
	}))
	defer server.Close()
	task := protocol.Task{Output: "results/expected"}
	got, err := New("key", time.Second).Work(t.Context(), runtime.Instance{URL: server.URL}, task)
	if err != nil || got.Output != task.Output || got.Bytes != 0 {
		t.Fatal(got, err)
	}
}

func TestReserveActive(t *testing.T) {
	paths := make(chan string, 2)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != "POST" || r.Header.Get("Authorization") != "Bearer secret" || r.Header.Get(protocol.WorkerIDHeader) != "abc" {
			t.Error("wrong method or missing worker authentication")
		}
		paths <- r.URL.Path
		w.WriteHeader(204)
	}))
	defer server.Close()
	c := New("secret", time.Second)
	i := runtime.Instance{ID: "abc", URL: server.URL}
	ctx, cancel := context.WithCancel(t.Context())
	release, err := c.ReserveActive(ctx, i)
	cancel()
	if err != nil {
		t.Fatal(err)
	}
	id, ok := strings.CutPrefix(<-paths, "/maintenance/adjust/")
	if !ok || !protocol.ValidID(id) {
		t.Fatal("invalid adjustment request")
	}
	if err := release(); err != nil {
		t.Fatal(err)
	}
	if got := <-paths; got != "/maintenance/release/"+id {
		t.Fatalf("wrong release path %s", got)
	}
}

func TestInvalidReplies(t *testing.T) {
	c := New("key", time.Second)
	for _, tc := range []struct {
		code      int
		body      string
		permanent bool
	}{
		{200, `{"id":"other","phase":"Ready","slots":1,"active":0}`, false},
		{200, `{"id":"abc","phase":"Ready","slots":1,"active":-1}`, false},
		{200, `{"id":"abc","phase":"Other","slots":1,"active":0}`, false},
		{200, `{"output":"results/other","bytes":1}`, false},
		{200, `{"output":"results/expected"}`, false},
		{200, `{"output":"results/expected","bytes":null}`, false},
		{200, `{"output":"results/expected","bytes":-1}`, false},
		{200, strings.Repeat(" ", protocol.MaxBody+1), false},
		{404, "private", true}, {409, "busy", false}, {429, "busy", false}, {503, "unavailable", false}, {307, "", false},
	} {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/redirect" {
				t.Error("followed redirect")
			}
			w.Header().Set("Location", "/redirect")
			w.WriteHeader(tc.code)
			fmt.Fprint(w, tc.body)
		}))
		i := runtime.Instance{ID: "abc", URL: server.URL}
		if _, err := c.Status(t.Context(), i); err == nil {
			t.Error("accepted invalid status")
		}
		if err := c.Drain(t.Context(), i); err == nil {
			t.Error("accepted invalid drain")
		}
		if release, err := c.ReserveActive(t.Context(), i); err == nil || release != nil {
			t.Error("accepted invalid adjustment")
		}
		if _, err := c.Work(t.Context(), i, protocol.Task{Output: "results/expected"}); err == nil || errors.Is(err, protocol.ErrRejected) != tc.permanent || strings.Contains(err.Error(), "private") {
			t.Error(tc.code, err)
		}
		server.Close()
	}
}

func TestLostReleaseRetriesSameReservation(t *testing.T) {
	var first string
	calls := 0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls++
		switch calls {
		case 1:
			first = strings.TrimPrefix(r.URL.Path, "/maintenance/adjust/")
		case 2, 3:
			if r.URL.Path != "/maintenance/release/"+first {
				t.Error("wrong release token")
			}
			if calls == 2 {
				w.WriteHeader(503)
				return
			}
		default:
			t.Error("unexpected retry")
		}
		w.WriteHeader(204)
	}))
	client := New("worker", time.Second)
	release, err := client.ReserveActive(t.Context(), runtime.Instance{ID: "one", URL: srv.URL})
	if err == nil {
		err = release()
	}
	srv.Close()
	if err != nil || calls != 3 {
		t.Fatal(calls, err)
	}
}
