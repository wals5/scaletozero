package main

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/wals5/scaletozero/internal/api"
	"github.com/wals5/scaletozero/internal/jobs"
	"github.com/wals5/scaletozero/internal/pool"
	"github.com/wals5/scaletozero/internal/protocol"
)

func TestArgumentErrors(t *testing.T) {
	for _, line := range []string{"", "bad", "image", "image build --output x", "submit", "submit s3://bad", "submit inputs/x --id ./bad", "submit inputs/x --timeout 3s", "job ../bad", "status extra", "cancel", "logs --json", "jobs --limit 0", "jobs --after /", "wait x --timeout -1s", "events --limit 501", "doctor extra"} {
		if err := run(strings.Fields(line)); err == nil {
			t.Errorf("accepted %q", line)
		}
	}
}
func TestLifecycleClient(t *testing.T) {
	s, err := jobs.Open(filepath.Join(t.TempDir(), "queue.db"), 2)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	h := api.WithInfo(s, func() pool.Snapshot { return pool.Snapshot{BlockedReason: "starting"} }, api.Info{Name: "batch", Runtime: "vm"}, "", func(m *http.ServeMux) {
		m.HandleFunc("GET /v1/template", func(w http.ResponseWriter, _ *http.Request) { w.Write([]byte(`{"state":"ready","bytes":123}`)) })
	})
	server := httptest.NewServer(h)
	defer server.Close()
	t.Setenv("STZ_URL", server.URL)
	ok := func(line string) {
		t.Helper()
		if err := run(strings.Fields(line)); err != nil {
			t.Fatal(line, err)
		}
	}
	fail := func(line, msg string) {
		t.Helper()
		if err := run(strings.Fields(line)); err == nil || !strings.Contains(err.Error(), msg) {
			t.Fatalf("%s: %v", line, err)
		}
	}
	for _, line := range []string{"help", "status", "status --json", "events", "jobs", "submit inputs/x --id a", "submit inputs/x --id a", "job a --json", "cancel a", "retry a --id b", "logs a", "events --json", "jobs --limit 1", "jobs --json"} {
		ok(line)
	}
	fail("job missing", "404")
	fail("wait a", "canceled")
	fail("wait b --timeout 60ms", "not canceled")
	fail("submit inputs/y --id b", "409")
	for _, id := range []string{"b", "c"} {
		if id == "c" {
			ok("submit inputs/x --id c --json")
		}
		task, claimed, err := s.Claim("w")
		if !claimed || err != nil || task.ID != id {
			t.Fatal(task, err)
		}
		if err = s.Finish(task, &protocol.Result{Output: task.Output}, "", false); err != nil {
			t.Fatal(err)
		}
		ok("wait " + id)
		ok("submit inputs/x --id " + id + " --json --wait")
	}
	fail("retry c", "409")
	fail("down", "STZ_URL")
	fail("logs", "only job history")
}
func TestDiscoverController(t *testing.T) {
	t.Setenv("STZ_HOME", t.TempDir())
	t.Setenv("STZ_URL", "")
	if a, err := discover(); err != nil || a != "http://127.0.0.1:7070" {
		t.Fatal(a, err)
	}
	if err := os.WriteFile(statePath(), []byte(`{"PID":1,"URL":"stale","Start":"invalid"}`), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := discover(); err == nil {
		t.Fatal("accepted stale PID")
	}
	if err := run([]string{"down"}); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(logPath(), []byte("example"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := printLog(); err != nil {
		t.Fatal(err)
	}
	if err := run([]string{"image", "build", "--image", "demo", "--output", logPath()}); err == nil {
		t.Fatal("overwrote a file")
	}
}
func TestStartAndStop(t *testing.T) {
	log, err := os.CreateTemp(t.TempDir(), "log")
	if err != nil {
		t.Fatal(err)
	}
	defer log.Close()
	if _, err = start("/bin/true", nil, log); err == nil {
		t.Fatal("no address")
	}
	if _, err = start("/no-such-controller", nil, log); err == nil {
		t.Fatal("missing binary")
	}
	c, err := start("/bin/sh", []string{"-c", "echo http://0.0.0.0:10001; exec sleep 30"}, log)
	if err != nil {
		t.Fatal(err)
	}
	defer c.stop()
	if !c.alive() || c.URL != "http://127.0.0.1:10001" {
		t.Fatal(c)
	}
	if err := c.stop(); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-c.exited:
		if err == nil || errors.Is(err, syscall.ESRCH) {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("not reaped")
	}
}
