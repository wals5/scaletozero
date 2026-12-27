package jobs

import (
	"errors"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/wals5/scaletozero/internal/protocol"
)

func openTest(t *testing.T, path string) *Store {
	t.Helper()
	s, err := Open(path, 2)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	return s
}

func submit(t *testing.T, s *Store, id string) {
	t.Helper()
	j, created, err := s.Submit(id, "inputs/data")
	if err != nil || !created || j.State != Queued {
		t.Fatalf("submit %s: %+v %v", id, j, err)
	}
}

func claim(t *testing.T, s *Store, id string) protocol.Task {
	t.Helper()
	task, ok, err := s.Claim("w")
	if err != nil || !ok || task.ID != id || !task.Valid() {
		t.Fatalf("expected %s, got %+v %v", id, task, err)
	}
	return task
}

func TestFIFORecoveryAndLateResults(t *testing.T) {
	path := filepath.Join(t.TempDir(), "db")
	s := openTest(t, path)
	submit(t, s, "a")
	submit(t, s, "b")
	a := claim(t, s, "a")
	if c, err := s.Counts(); c != (Counts{1, 1}) || err != nil {
		t.Fatal(c, err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	s = openTest(t, path)
	b := claim(t, s, "b")
	retry := claim(t, s, "a")
	if a.Output == retry.Output {
		t.Fatal("reused failed attempt key")
	}
	if err := s.Finish(a, &protocol.Result{Output: a.Output}, "", false); !errors.Is(err, ErrStale) {
		t.Fatal(err)
	}
	if err := s.Finish(retry, &protocol.Result{Output: a.Output}, "", false); err == nil {
		t.Fatal("accepted incorrect result")
	}
	if err := s.Finish(retry, &protocol.Result{Output: retry.Output, Bytes: 2}, "", false); err != nil {
		t.Fatal(err)
	}
	if err := s.Finish(retry, nil, "late failure", true); !errors.Is(err, ErrStale) {
		t.Fatal(err)
	}
	if err := s.Finish(b, nil, "bad input", false); err != nil {
		t.Fatal(err)
	}
	if _, ok, err := s.Claim("w"); ok || err != nil {
		t.Fatal(ok, err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	s = openTest(t, path)
	j, err := s.Get("a")
	if err != nil || j.State != Succeeded || j.Attempts != 2 || j.Result == nil || j.Result.Output != retry.Output || j.Error != "" {
		t.Fatal(j, err)
	}
	j, err = s.Get("b")
	if err != nil || j.State != Failed || j.Attempts != 1 || j.Error != "bad input" {
		t.Fatal(j, err)
	}
	if c, err := s.Counts(); c != (Counts{}) || err != nil {
		t.Fatal(c, err)
	}
}

func TestRetryLimitIncludesRestarts(t *testing.T) {
	path := filepath.Join(t.TempDir(), "db")
	s := openTest(t, path)
	submit(t, s, "a")
	if err := s.Finish(claim(t, s, "a"), nil, "busy", true); err != nil {
		t.Fatal(err)
	}
	claim(t, s, "a")
	s.Close()
	s = openTest(t, path)
	j, err := s.Get("a")
	if err != nil || j.State != Failed || j.Attempts != 2 {
		t.Fatal(j, err)
	}
	if _, ok, err := s.Claim("w"); ok || err != nil {
		t.Fatal(ok, err)
	}
}

func TestConcurrentIdempotentSubmit(t *testing.T) {
	s := openTest(t, filepath.Join(t.TempDir(), "db"))
	var created atomic.Int32
	var wg sync.WaitGroup
	for range 30 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, ok, err := s.Submit("job", "inputs/a")
			if err != nil {
				t.Error(err)
			}
			if ok {
				created.Add(1)
			}
		}()
	}
	wg.Wait()
	if created.Load() != 1 {
		t.Fatal(created.Load())
	}
	if _, _, err := s.Submit("job", "inputs/b"); !errors.Is(err, ErrConflict) {
		t.Fatal(err)
	}
	if _, _, err := s.Submit("job", "inputs/../db"); !errors.Is(err, ErrInvalid) {
		t.Fatal(err)
	}
	if _, err := s.Get("absent"); !errors.Is(err, ErrMissing) {
		t.Fatal(err)
	}
	if c, err := s.Counts(); c != (Counts{Queued: 1}) || err != nil {
		t.Fatal(c, err)
	}
}

func TestSubmittedCoalescesOnlyNewJobs(t *testing.T) {
	s := openTest(t, filepath.Join(t.TempDir(), "db"))
	submit(t, s, "first")
	submit(t, s, "second")
	select {
	case <-s.Submitted():
		if c, err := s.Counts(); err != nil || c.Queued != 2 {
			t.Fatal("wake without durable jobs", c, err)
		}
	default:
		t.Fatal("missing submission notice")
	}
	if _, created, err := s.Submit("first", "inputs/data"); err != nil || created {
		t.Fatal(created, err)
	}
	if _, _, err := s.Submit("second", "inputs/other"); !errors.Is(err, ErrConflict) {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	if _, _, err := s.Submit("third", "inputs/data"); err == nil {
		t.Fatal("commit on closed store")
	}
	select {
	case <-s.Submitted():
		t.Fatal("duplicate or failed submission left an extra notice")
	default:
	}
}

// Claim is durable before the dispatcher can write a byte to the worker.
func TestCrashBeforeFirstDispatchConsumesAttempt(t *testing.T) {
	path := filepath.Join(t.TempDir(), "queue")
	s, err := Open(path, 1)
	if err != nil {
		t.Fatal(err)
	}
	submit(t, s, "unsent")
	claim(t, s, "unsent")
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	s, err = Open(path, 1)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	j, err := s.Get("unsent")
	if err != nil || j.State != Failed || j.Attempts != 1 || j.Result != nil {
		t.Fatal(j, err)
	}
}
