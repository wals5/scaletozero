package jobs

import (
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"time"

	bolt "go.etcd.io/bbolt"
)

var (
	metadata     = []byte("metadata")
	revisionKey  = []byte("revision")
	pendingIndex = []byte("pending-by-id")
	history      = []byte("events")
)

func (s *Store) Revision() string { return s.revision }
func (s *Store) MaxAttempts() int { return s.maxAttempts }

// A controller owns exactly one pool. The revision is immutable even when
// drained, since completed IDs still name results in the original namespace.
func (s *Store) bind(tx *bolt.Tx, adopt bool) error {
	meta := tx.Bucket(metadata)
	if err := checkRevision(tx, s.revision, adopt); err != nil {
		return err
	}
	if meta.Get(revisionKey) != nil {
		return nil
	}
	b := tx.Bucket(records)
	if k, _ := b.Cursor().First(); k != nil {
		// Do not mutate a bucket while traversing it. Legacy records take
		// their revision from the database and acquire it on the next write.
		if err := tx.Bucket(queue).ForEach(func(k, id []byte) error { return indexPending(tx, string(id), k) }); err != nil {
			return err
		}
	}
	return meta.Put(revisionKey, []byte(s.revision))
}

// Sequence on the reverse index is the pending count, separate from FIFO IDs.
func indexPending(tx *bolt.Tx, id string, k []byte) error {
	b := tx.Bucket(pendingIndex)
	if err := b.Put([]byte(id), k); err != nil {
		return err
	}
	return b.SetSequence(b.Sequence() + 1)
}
func removePending(tx *bolt.Tx, id string) error {
	b := tx.Bucket(pendingIndex)
	key := b.Get([]byte(id))
	q := tx.Bucket(queue)
	if b.Sequence() == 0 || key == nil || string(q.Get(key)) != id {
		return errors.New("inconsistent pending queue")
	}
	if err := q.Delete(key); err != nil {
		return err
	}
	if err := b.Delete([]byte(id)); err != nil {
		return err
	}
	return b.SetSequence(b.Sequence() - 1)
}

// No active task is interrupted. A cancellation racing Claim either removes
// the queued item or reports a conflict, never a false successful stop.
func (s *Store) Cancel(id string) (j Job, err error) {
	changed := false
	err = s.db.Update(func(tx *bolt.Tx) error {
		var e error
		j, e = read(tx, id)
		if e != nil || j.State == Canceled {
			return e
		}
		if j.State != Queued {
			return fmt.Errorf("%w: only queued jobs can be canceled, job is %s", ErrState, j.State)
		}
		if e = removePending(tx, id); e != nil {
			return e
		}
		j.State = Canceled
		changed = true
		if e = save(tx, j); e != nil {
			return e
		}
		j, e = read(tx, id)
		return e
	})
	if err == nil && changed {
		select {
		case s.submitted <- struct{}{}:
		default:
		}
	}
	return
}

func (s *Store) List(after string, limit int) ([]Job, string, error) {
	if limit < 1 || limit > 500 {
		return nil, "", errors.New("limit must be 1..500")
	}
	out := []Job{}
	next := ""
	err := s.db.View(func(tx *bolt.Tx) error {
		c := tx.Bucket(records).Cursor()
		k, v := c.Seek([]byte(after))
		if string(k) == after && k != nil {
			k, v = c.Next()
		}
		for ; k != nil; k, v = c.Next() {
			if len(out) == limit {
				next = out[len(out)-1].ID
				break
			}
			var j Job
			if err := json.Unmarshal(v, &j); err != nil {
				return err
			}
			if j.Revision == "" {
				j.Revision = s.revision
			}
			out = append(out, j)
		}
		return nil
	})
	return out, next, err
}

const historySize = 2048

type Event struct {
	At       time.Time `json:"at"`
	Job      string    `json:"job"`
	State    State     `json:"state"`
	Attempts int       `json:"attempts"`
	Worker   string    `json:"worker,omitempty"`
	Error    string    `json:"error,omitempty"`
}

func record(tx *bolt.Tx, j Job) error {
	b := tx.Bucket(history)
	seq, err := b.NextSequence()
	if err != nil {
		return err
	}
	if seq > historySize {
		if err = b.Delete(binary.BigEndian.AppendUint64(nil, seq-historySize)); err != nil {
			return err
		}
	}
	raw, err := json.Marshal(Event{j.UpdatedAt, j.ID, j.State, j.Attempts, j.Worker, j.Error})
	if err != nil {
		return err
	}
	return b.Put(binary.BigEndian.AppendUint64(nil, seq), raw)
}

func (s *Store) Events(id string, limit int) ([]Event, error) {
	out := []Event{}
	err := s.db.View(func(tx *bolt.Tx) error {
		if id != "" {
			if _, err := read(tx, id); err != nil {
				return err
			}
		}
		c := tx.Bucket(history).Cursor()
		for k, v := c.Last(); k != nil && len(out) < limit; k, v = c.Prev() {
			var event Event
			if err := json.Unmarshal(v, &event); err != nil {
				return err
			}
			if id == "" || event.Job == id {
				out = append(out, event)
			}
		}
		return nil
	})
	return out, err
}

// CheckRevision is a read-only preflight. It must never recover a lease.
func CheckRevision(path string, revision string, adopt bool) error {
	if _, err := os.Stat(path); errors.Is(err, os.ErrNotExist) {
		d, err := os.Stat(filepath.Dir(path))
		if err != nil {
			return err
		}
		if !d.IsDir() {
			return errors.New("database parent must be a directory")
		}
		return nil
	}
	db, err := bolt.Open(path, 0600, &bolt.Options{ReadOnly: true, Timeout: time.Second})
	if err != nil {
		return fmt.Errorf("check %s (stop any running controller first): %w", path, err)
	}
	defer db.Close()
	return db.View(func(tx *bolt.Tx) error { return checkRevision(tx, revision, adopt) })
}
func checkRevision(tx *bolt.Tx, revision string, adopt bool) error {
	if b := tx.Bucket(metadata); b != nil {
		if rev := b.Get(revisionKey); rev != nil {
			if string(rev) != revision {
				return fmt.Errorf("engine revision mismatch: database %s, configured %s. Restore the original engine or select a new --db", rev, revision)
			}
			return nil
		}
	}
	if b := tx.Bucket(records); b != nil && !adopt {
		if key, _ := b.Cursor().First(); key != nil {
			return errors.New("legacy queue has no engine revision. Verify the original engine and use --adopt-legacy-db once, or select a new --db")
		}
	}
	return nil
}
