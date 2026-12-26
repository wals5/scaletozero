// Package jobs owns the durable FIFO and the one authoritative result pointer
// per job. A controller holds an exclusive lock on the database for its lifetime.
package jobs

import (
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/wals5/scaletozero/internal/protocol"
	bolt "go.etcd.io/bbolt"
)

type State string

const (
	Queued    State = "queued"
	Running   State = "running"
	Succeeded State = "succeeded"
	Failed    State = "failed"
	Canceled  State = "canceled"
)

type Job struct {
	Revision    string           `json:"revision"`
	RetryOf     string           `json:"retry_of,omitempty"`
	SubmittedAt time.Time        `json:"submitted_at"`
	UpdatedAt   time.Time        `json:"updated_at"`
	ID          string           `json:"id"`
	Input       string           `json:"input"`
	State       State            `json:"state"`
	Attempts    int              `json:"attempts"`
	Worker      string           `json:"worker,omitempty"`
	Attempt     string           `json:"attempt,omitempty"`
	Result      *protocol.Result `json:"result,omitempty"`
	Error       string           `json:"error,omitempty"`
}

type Store struct {
	revision    string
	db          *bolt.DB
	maxAttempts int
	submitted   chan struct{}
}

var (
	ErrConflict = errors.New("job ID is already bound to another input")
	ErrMissing  = errors.New("job not found")
	ErrInvalid  = errors.New("invalid job ID or input key")
	ErrState    = errors.New("operation not allowed in the current job state")
	ErrStale    = errors.New("attempt is no longer current")
	records     = []byte("jobs")
	queue       = []byte("queue")
	leases      = []byte("leases")
)

func Open(path string, maxAttempts int) (*Store, error) {
	return OpenBound(path, maxAttempts, "default", false)
}

// OpenBound verifies engine compatibility before recovering any leases.
func OpenBound(path string, maxAttempts int, revision string, adoptLegacy bool) (*Store, error) {
	if revision == "" {
		return nil, errors.New("engine revision required")
	}
	if maxAttempts < 1 {
		return nil, errors.New("max attempts must be positive")
	}
	db, err := bolt.Open(path, 0600, &bolt.Options{Timeout: time.Second})
	if err != nil {
		return nil, err
	}
	s := &Store{revision: revision, db: db, maxAttempts: maxAttempts, submitted: make(chan struct{}, 1)}
	if err = db.Update(func(tx *bolt.Tx) error { return s.recover(tx, adoptLegacy) }); err != nil {
		db.Close()
		return nil, err
	}
	return s, nil
}

func (s *Store) Close() error { return s.db.Close() }

// Submitted wakes the single scheduler after a new Submit commits. Bursts
// coalesce, so the scheduler always reads the durable queue on wake and boot.
func (s *Store) Submitted() <-chan struct{} { return s.submitted }

// No worker from an earlier controller can publish through this transaction.
// A retry always uses a different output key, even if the old child is alive.
func (s *Store) recover(tx *bolt.Tx, adoptLegacy bool) error {
	for _, name := range [][]byte{records, queue, leases, metadata, pendingIndex, history} {
		if _, err := tx.CreateBucketIfNotExists(name); err != nil {
			return err
		}
	}
	if err := s.bind(tx, adoptLegacy); err != nil {
		return err
	}
	pending := tx.Bucket(leases)
	for k, _ := pending.Cursor().First(); k != nil; k, _ = pending.Cursor().First() {
		j, err := read(tx, string(k))
		if err != nil {
			return err
		}
		if err = s.complete(tx, j, nil, "controller restarted during execution", true); err != nil {
			return err
		}
	}
	return nil
}

func read(tx *bolt.Tx, id string) (Job, error) {
	v := tx.Bucket(records).Get([]byte(id))
	if v == nil {
		return Job{}, ErrMissing
	}
	var j Job
	err := json.Unmarshal(v, &j)
	if j.Revision == "" {
		j.Revision = string(tx.Bucket(metadata).Get(revisionKey))
	}
	return j, err
}

func save(tx *bolt.Tx, j Job) error {
	j.UpdatedAt = time.Now().UTC()
	if err := record(tx, j); err != nil {
		return err
	}
	v, err := json.Marshal(j)
	if err != nil {
		return err
	}
	return tx.Bucket(records).Put([]byte(j.ID), v)
}

func enqueue(tx *bolt.Tx, j Job) error {
	q := tx.Bucket(queue)
	seq, err := q.NextSequence()
	if err != nil {
		return err
	}
	key := binary.BigEndian.AppendUint64(nil, seq)
	if err = indexPending(tx, j.ID, key); err != nil {
		return err
	}
	if err = q.Put(key, []byte(j.ID)); err != nil {
		return err
	}
	j.State = Queued
	j.Worker = ""
	j.Attempt = ""
	return save(tx, j)
}

func (s *Store) Submit(id, input string) (j Job, created bool, err error) {
	return s.submit(id, input, "")
}

func (s *Store) Retry(original, id string) (Job, bool, error) {
	if !protocol.ValidID(original) || original == id {
		return Job{}, false, ErrInvalid
	}
	return s.submit(id, "", original)
}

func (s *Store) submit(id, input, original string) (j Job, created bool, err error) {
	if !protocol.ValidID(id) || (original == "" && !protocol.ValidInput(input)) {
		return Job{}, false, ErrInvalid
	}
	err = s.db.Update(func(tx *bolt.Tx) error {
		if original != "" {
			source, e := read(tx, original)
			if e != nil {
				return e
			}
			if source.State != Failed && source.State != Canceled {
				return fmt.Errorf("%w: retry requires a failed or canceled job", ErrState)
			}
			input = source.Input
		}
		prev, e := read(tx, id)
		if e == nil {
			if prev.Input != input || (original != "" && original != prev.RetryOf) {
				return ErrConflict
			}
			j = prev
			return nil
		}
		if !errors.Is(e, ErrMissing) {
			return e
		}
		j = Job{ID: id, Input: input, State: Queued, Revision: s.revision, RetryOf: original, SubmittedAt: time.Now().UTC()}
		created = true
		if e := enqueue(tx, j); e != nil {
			return e
		}
		j, e = read(tx, j.ID)
		return e
	})
	if err == nil && created {
		select {
		case s.submitted <- struct{}{}:
		default:
		}
	}
	return
}

func (s *Store) Get(id string) (j Job, err error) {
	err = s.db.View(func(tx *bolt.Tx) error {
		var e error
		j, e = read(tx, id)
		return e
	})
	return
}

type Counts struct {
	Queued  int `json:"queued"`
	Running int `json:"running"`
}

func (s *Store) Counts() (c Counts, err error) {
	err = s.db.View(func(tx *bolt.Tx) error {
		// Cancellation can remove an arbitrary entry, leaving gaps in FIFO keys.
		c.Queued = int(tx.Bucket(pendingIndex).Sequence())
		c.Running = tx.Bucket(leases).Stats().KeyN
		return nil
	})
	return
}

// Claim and Finish are the only transitions into and out of Running.
func (s *Store) Claim(worker string) (task protocol.Task, ok bool, err error) {
	err = s.db.Update(func(tx *bolt.Tx) error {
		q := tx.Bucket(queue)
		k, id := q.Cursor().First()
		if k == nil {
			return nil
		}
		j, e := read(tx, string(id))
		if e != nil {
			return e
		}
		if j.State != Queued {
			return fmt.Errorf("job %s is not queued", j.ID)
		}
		if e = removePending(tx, j.ID); e != nil {
			return e
		}
		j.State = Running
		j.Worker = worker
		j.Attempts++
		j.Attempt = protocol.NewID()
		j.Error = ""
		if e = tx.Bucket(leases).Put([]byte(j.ID), []byte(j.Attempt)); e != nil {
			return e
		}
		task = protocol.Task{ID: j.ID, Attempt: j.Attempt, Input: j.Input, Output: protocol.OutputKey(j.ID, j.Attempt)}
		ok = true
		return save(tx, j)
	})
	return
}

func (s *Store) Finish(task protocol.Task, result *protocol.Result, reason string, retry bool) error {
	return s.db.Update(func(tx *bolt.Tx) error {
		j, err := read(tx, task.ID)
		if err != nil {
			return err
		}
		if j.State != Running || j.Attempt != task.Attempt || j.Input != task.Input {
			return ErrStale
		}
		if result != nil && (result.Output != protocol.OutputKey(j.ID, j.Attempt) || result.Bytes < 0) {
			return errors.New("invalid result for attempt")
		}
		return s.complete(tx, j, result, reason, retry)
	})
}

func (s *Store) complete(tx *bolt.Tx, j Job, result *protocol.Result, reason string, retry bool) error {
	if err := tx.Bucket(leases).Delete([]byte(j.ID)); err != nil {
		return err
	}
	if result != nil {
		j.Result = result
		j.State = Succeeded
	} else {
		j.Error = reason
		if retry && j.Attempts < s.maxAttempts {
			return enqueue(tx, j)
		}
		j.State = Failed
	}
	return save(tx, j)
}
