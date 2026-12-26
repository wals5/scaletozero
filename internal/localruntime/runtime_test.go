package localruntime

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestReadAddress(t *testing.T) {
	for _, addr := range []string{"http://127.0.0.1:41", "http://[::1]:12000"} {
		if got, err := readAddress(strings.NewReader(addr + "\n")); err != nil || got != addr {
			t.Fatalf("valid address rejected: %q, %v", got, err)
		}
	}
	for _, line := range []string{
		"http://127.0.0.1:0\n", "http://0.0.0.0:8080\n", "http://[::]:8001\n", "http://example.org:9000\n",
		"http://127.0.0.1:83/path\n", "http://user@127.0.0.1:12\n", "http://127.0.0.1:80", "bad\n", strings.Repeat("a", 4096) + "\n",
	} {
		if _, err := readAddress(strings.NewReader(line)); err == nil {
			t.Errorf("accepted invalid first line %.80q", line)
		}
	}
}

func TestInvalidLaunch(t *testing.T) {
	if _, err := New(os.Args[0], nil, ""); err == nil {
		t.Fatal("accepted missing token")
	}
	r, err := New(os.Args[0], nil, "test-only")
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := r.Create(ctx, "w1"); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancellation: %v", err)
	}
	if _, err := r.Create(t.Context(), ""); err == nil {
		t.Fatal("accepted missing ID")
	}
	if live, err := r.List(t.Context()); err != nil || len(live) != 0 {
		t.Fatalf("unexpected workers: %+v, %v", live, err)
	}
}

func TestStartupFailureReportsSupervisorExit(t *testing.T) {
	r, err := New("/bin/false", nil, "test-only")
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	if _, err := r.Create(t.Context(), "early"); err == nil ||
		!strings.Contains(err.Error(), "compute_ctl startup failed") || !strings.Contains(err.Error(), "exit status 1") {
		t.Fatal("missing failed supervisor exit status", err)
	}
	if items, err := r.List(t.Context()); err != nil || len(items) != 0 {
		t.Fatal("failed launch left a slot occupied", items, err)
	}
}

func TestExitStatusIsScopedToObservedUID(t *testing.T) {
	path := filepath.Join(t.TempDir(), "short-lived")
	if err := os.WriteFile(path, []byte("#!/bin/sh\necho http://127.0.0.1:8080\nexit 17\n"), 0700); err != nil {
		t.Fatal(err)
	}
	r, err := New(path, nil, "test-only")
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	i, err := r.Create(t.Context(), "one")
	if err != nil {
		t.Fatal(err)
	}
	r.mu.Lock()
	done := r.workers[i.ID].done
	r.mu.Unlock()
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("supervisor failed to exit")
	}
	if err := r.ExitError(i); err == nil || err.Error() != "exit status 17" {
		t.Fatal(err)
	}
	stale := i
	stale.UID = "replaced"
	if r.ExitError(stale) != nil {
		t.Fatal("attributed an exit to the wrong UID")
	}
	if err := r.Delete(t.Context(), i); err != nil || r.ExitError(i) != nil {
		t.Fatal("retained an old exit", err)
	}
}
