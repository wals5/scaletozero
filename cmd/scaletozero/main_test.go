package main

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/wals5/scaletozero/internal/jobs"
)

func TestShutdownPersistsPendingQueue(t *testing.T) {
	t.Setenv("STZ_API_TOKEN", "test")
	t.Setenv("STZ_WORKER_TOKEN", "")
	path := filepath.Join(t.TempDir(), "db")
	c, err := parse([]string{"--db=" + path, "--interval=1h", "--compute-ctl=/bin/true", "--", "/bin/true"})
	if err != nil {
		t.Fatal(err)
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- serve(ctx, c, ln) }()
	request := func(method, path, body string, code int) {
		t.Helper()
		req, err := http.NewRequestWithContext(ctx, method, "http://"+ln.Addr().String()+path, strings.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Authorization", "Bearer test")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		if resp.StatusCode != code {
			t.Fatal(resp.Status)
		}
	}
	request("GET", "/healthz", "", 200)
	// The stub exits cleanly without announcing readiness, even if woken immediately.
	for i := range 3 {
		request("POST", "/v1/jobs", fmt.Sprintf(`{"id":"job%d","input":"inputs/file"}`, i), 202)
	}
	cancel()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if err := c.prepare(); err != nil {
		t.Fatal(err)
	}
	store, err := jobs.OpenBound(path, c.maxAttempts, c.revision, false)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	if counts, err := store.Counts(); err != nil || counts != (jobs.Counts{Queued: 3}) {
		t.Fatal(counts, err)
	}
}

func TestDoctorChecksListenerConflictsBeforeStarting(t *testing.T) {
	busy, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer busy.Close()
	for _, tc := range []struct{ flag, want string }{
		{"--listen=127.0.0.1:99999", "management endpoint"},
		{"--listen=" + busy.Addr().String(), "management endpoint"},
		{"--engine-port=" + fmt.Sprint(busy.Addr().(*net.TCPAddr).Port), "engine endpoint"},
	} {
		c, err := parse([]string{"--adapter=service", "--compute-ctl=/bin/true", "--endpoint=127.0.0.1:0", tc.flag, "--", "/bin/true"})
		if err != nil {
			t.Fatal(err)
		}
		if err := check(c); err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Fatalf("%s: %v", tc.flag, err)
		}
	}
}
