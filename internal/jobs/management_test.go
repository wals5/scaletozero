package jobs

import (
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/wals5/scaletozero/internal/protocol"
	bolt "go.etcd.io/bbolt"
)

func checkCounts(t *testing.T, s *Store, queued, running int) {
	t.Helper()
	if got, err := s.Counts(); err != nil || got != (Counts{Queued: queued, Running: running}) {
		t.Fatalf("expected %d queued and %d running, got %+v (%v)", queued, running, got, err)
	}
}

func TestCancelRacingClaim(t *testing.T) {
	s := openTest(t, filepath.Join(t.TempDir(), "db"))
	for n := range 32 {
		id := fmt.Sprintf("job%d", n)
		submit(t, s, id)
		start := make(chan struct{})
		var wg sync.WaitGroup
		var task protocol.Task
		var claimed bool
		var canceled Job
		var claimErr, cancelErr error
		wg.Add(2)
		go func() {
			defer wg.Done()
			<-start
			task, claimed, claimErr = s.Claim("worker")
		}()
		go func() {
			defer wg.Done()
			<-start
			canceled, cancelErr = s.Cancel(id)
		}()
		close(start)
		wg.Wait()
		if claimErr != nil {
			t.Fatal(claimErr)
		}
		if claimed {
			if task.ID != id || !errors.Is(cancelErr, ErrState) {
				t.Fatal("canceled a running job", task, cancelErr)
			}
			checkCounts(t, s, 0, 1)
			if err := s.Finish(task, &protocol.Result{Output: task.Output}, "", false); err != nil {
				t.Fatal(err)
			}
		} else if cancelErr != nil || canceled.State != Canceled || canceled.Attempts != 0 {
			t.Fatal("missing cancellation", canceled, cancelErr)
		}
		checkCounts(t, s, 0, 0)
	}
}

func TestCancelGapsAndIdempotentRetry(t *testing.T) {
	s := openTest(t, filepath.Join(t.TempDir(), "db"))
	for _, id := range []string{"first", "middle", "third", "tail"} {
		submit(t, s, id)
	}
	if _, err := s.Cancel("missing"); !errors.Is(err, ErrMissing) {
		t.Fatal(err)
	}
	for range 2 {
		if j, err := s.Cancel("middle"); err != nil || j.State != Canceled || j.UpdatedAt.Before(j.SubmittedAt) {
			t.Fatal(j, err)
		}
	}
	checkCounts(t, s, 3, 0)
	if ev, err := s.Events("middle", 10); err != nil || len(ev) != 2 || ev[0].State != Canceled || ev[1].State != Queued {
		t.Fatal(ev, err)
	}
	first := claim(t, s, "first")
	checkCounts(t, s, 2, 1)
	if _, _, err := s.Retry("first", "new"); !errors.Is(err, ErrState) {
		t.Fatal("retried running job", err)
	}
	if err := s.Finish(first, nil, "cannot open input", false); err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	var created atomic.Int32
	for range 12 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			j, fresh, err := s.Retry("first", "copy")
			if err != nil || j.RetryOf != "first" || j.Input != first.Input || j.Attempts != 0 ||
				j.SubmittedAt.IsZero() || j.UpdatedAt.Before(j.SubmittedAt) || j.Revision != s.Revision() {
				t.Errorf("unexpected retry: %+v %v", j, err)
			}
			if fresh {
				created.Add(1)
			}
		}()
	}
	wg.Wait()
	if created.Load() != 1 {
		t.Fatal("duplicate retry", created.Load())
	}
	checkCounts(t, s, 3, 0)
	for _, tc := range []struct {
		from, to string
		want     error
	}{
		{"first", "first", ErrInvalid}, {"missing", "another", ErrMissing},
		{"first", "third", ErrConflict}, {"middle", "copy", ErrConflict}, {"tail", "new", ErrState},
	} {
		if _, _, err := s.Retry(tc.from, tc.to); !errors.Is(err, tc.want) {
			t.Errorf("%s -> %s got %v, want %v", tc.from, tc.to, err, tc.want)
		}
	}
	if _, err := s.Cancel("tail"); err != nil {
		t.Fatal(err)
	}
	if _, fresh, err := s.Retry("middle", "recovered"); err != nil || !fresh {
		t.Fatal(fresh, err)
	}
	for _, id := range []string{"third", "copy", "recovered"} {
		task := claim(t, s, id)
		if err := s.Finish(task, &protocol.Result{Output: task.Output}, "", false); err != nil {
			t.Fatal(err)
		}
	}
	if j, fresh, err := s.Retry("first", "copy"); err != nil || fresh || j.State != Succeeded {
		t.Fatal("replayed a completed retry", j, fresh, err)
	}
	if _, _, err := s.Retry("copy", "again"); !errors.Is(err, ErrState) {
		t.Fatal("retried a successful job", err)
	}
	if j, err := s.Get("first"); err != nil || j.State != Failed || j.Attempts != 1 || j.Error != "cannot open input" {
		t.Fatal("retry changed its source", j, err)
	}
	checkCounts(t, s, 0, 0)
}

func TestHistoryRetentionAndJobPagination(t *testing.T) {
	s := openTest(t, filepath.Join(t.TempDir(), "db"))
	id := func(n int) string { return fmt.Sprintf("job%05d", n) }
	const total = historySize + 3
	// Exercise the real record and pruning path in a single write transaction.
	if err := s.db.Update(func(tx *bolt.Tx) error {
		for i := range total {
			if err := save(tx, Job{ID: id(i), Input: "inputs/data", Revision: s.Revision(), State: Failed}); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	events, err := s.Events("", total)
	if err != nil || len(events) != historySize {
		t.Fatal(len(events), err)
	}
	for i, e := range events {
		if e.Job != id(total-1-i) || e.At.IsZero() {
			t.Fatalf("event %d out of order: %+v", i, e)
		}
	}
	if ev, err := s.Events(id(2), 1); err != nil || len(ev) != 0 {
		t.Fatal("removed event still present", ev, err)
	}
	if ev, err := s.Events(id(3), 1); err != nil || len(ev) != 1 || ev[0].Job != id(3) {
		t.Fatal("applied limit before filtering", ev, err)
	}
	if _, err := s.Events("missing", 1); !errors.Is(err, ErrMissing) {
		t.Fatal(err)
	}
	for _, limit := range []int{0, 501} {
		if _, _, err := s.List("", limit); err == nil {
			t.Fatal("allowed invalid page size", limit)
		}
	}
	seen, cursor := 0, ""
	for {
		page, next, err := s.List(cursor, 137)
		if err != nil || len(page) == 0 || len(page) > 137 {
			t.Fatal(len(page), next, err)
		}
		for _, j := range page {
			if j.ID != id(seen) {
				t.Fatal("duplicate or skipped job", seen, j.ID)
			}
			seen++
		}
		if next == "" {
			break
		}
		if next != page[len(page)-1].ID || seen >= total {
			t.Fatal("unexpected cursor", next)
		}
		cursor = next
	}
	if seen != total {
		t.Fatal("truncating history removed jobs", seen)
	}
}

func boundStore(t *testing.T, path, revision string, adopt bool) *Store {
	t.Helper()
	s, err := OpenBound(path, 2, revision, adopt)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	if s.Revision() != revision || s.MaxAttempts() != 2 {
		t.Fatal(s.Revision(), s.MaxAttempts())
	}
	return s
}

func TestBoundRevisionCheckedBeforeInterruptRecovery(t *testing.T) {
	path := filepath.Join(t.TempDir(), "db")
	if err := CheckRevision(path, "v1", false); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(path); !os.IsNotExist(err) {
		t.Fatal("preflight created a database", err)
	}
	if _, err := OpenBound(path, 2, "", false); err == nil {
		t.Fatal("allowed empty revision")
	}
	s := boundStore(t, path, "v1", false)
	submit(t, s, "active")
	submit(t, s, "pending")
	lost := claim(t, s, "active")
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	if err := CheckRevision(path, "v1", false); err != nil {
		t.Fatal(err)
	}
	for _, adopt := range []bool{false, true} {
		if err := CheckRevision(path, "v2", adopt); err == nil {
			t.Fatal("preflight accepted conflicting revision")
		}
		if wrong, err := OpenBound(path, 2, "v2", adopt); err == nil {
			wrong.Close()
			t.Fatal("rebound a versioned queue")
		}
	}
	raw, err := bolt.Open(path, 0600, &bolt.Options{ReadOnly: true})
	if err != nil {
		t.Fatal(err)
	}
	err = raw.View(func(tx *bolt.Tx) error {
		if got := string(tx.Bucket(leases).Get([]byte("active"))); got != lost.Attempt {
			return fmt.Errorf("preflight or failed open changed the lease: %q", got)
		}
		return nil
	})
	raw.Close()
	if err != nil {
		t.Fatal(err)
	}
	s = boundStore(t, path, "v1", false)
	checkCounts(t, s, 2, 0)
	pending := claim(t, s, "pending")
	if err := s.Finish(pending, &protocol.Result{Output: pending.Output}, "", false); err != nil {
		t.Fatal(err)
	}
	retry := claim(t, s, "active")
	if retry.Output == lost.Output {
		t.Fatal("reused an interrupted attempt")
	}
	if err := s.Finish(lost, &protocol.Result{Output: lost.Output}, "", false); !errors.Is(err, ErrStale) {
		t.Fatal("published a stale result", err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	s = boundStore(t, path, "v1", false)
	checkCounts(t, s, 0, 0)
	if j, err := s.Get("active"); err != nil || j.Revision != "v1" || j.State != Failed || j.Attempts != 2 {
		t.Fatal(j, err)
	}
	events, err := s.Events("active", 5)
	if err != nil || len(events) != 5 || events[0].State != Failed || events[2].State != Queued || events[2].Error == "" {
		t.Fatal("missing recovery transitions", events, err)
	}
}

func TestLegacyAdoptionRebuildsIndexAndRecoversLeases(t *testing.T) {
	path := filepath.Join(t.TempDir(), "legacy")
	db, err := bolt.Open(path, 0600, nil)
	if err != nil {
		t.Fatal(err)
	}
	// Use the original three-bucket layout, without revision or reverse index.
	err = db.Update(func(tx *bolt.Tx) error {
		for _, name := range [][]byte{queue, records, leases} {
			if _, err := tx.CreateBucket(name); err != nil {
				return err
			}
		}
		q, jobs := tx.Bucket(queue), tx.Bucket(records)
		if err := q.SetSequence(7); err != nil {
			return err
		}
		if err := q.Put(binary.BigEndian.AppendUint64(nil, 7), []byte("waiting")); err != nil {
			return err
		}
		if err := jobs.Put([]byte("waiting"), []byte(`{"id":"waiting","input":"inputs/data","state":"queued"}`)); err != nil {
			return err
		}
		if err := jobs.Put([]byte("active"), []byte(`{"id":"active","input":"inputs/data","state":"running","attempt":"lost","attempts":1}`)); err != nil {
			return err
		}
		return tx.Bucket(leases).Put([]byte("active"), []byte("lost"))
	})
	db.Close()
	if err != nil {
		t.Fatal(err)
	}
	if err := CheckRevision(path, "engine", true); err != nil {
		t.Fatal(err)
	}
	if err := CheckRevision(path, "engine", false); err == nil {
		t.Fatal("preflight silently adopted legacy jobs")
	}
	if wrong, err := OpenBound(path, 2, "engine", false); err == nil {
		wrong.Close()
		t.Fatal("implicitly adopted legacy jobs")
	}
	s := boundStore(t, path, "engine", true)
	checkCounts(t, s, 2, 0)
	if j, err := s.Get("waiting"); err != nil || j.Revision != "engine" {
		t.Fatal(j, err)
	}
	if list, _, err := s.List("", 10); err != nil || len(list) != 2 || list[0].Revision != "engine" || list[1].Revision != "engine" {
		t.Fatal(list, err)
	}
	if _, err := s.Cancel("waiting"); err != nil {
		t.Fatal("legacy job missing from pending index", err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	s = boundStore(t, path, "engine", false)
	checkCounts(t, s, 1, 0)
	claim(t, s, "active")
	if j, err := s.Get("active"); err != nil || j.Attempts != 2 || j.State != Running || j.Revision != "engine" {
		t.Fatal(j, err)
	}
}
