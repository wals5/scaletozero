// Package objectworker provides a synchronous engine and shared object I/O.
// Only object references cross the control API.
package objectworker

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"io/fs"
	"log"
	"net/http"
	"sync"
	"time"

	"github.com/wals5/scaletozero/internal/protocol"
)

// Store reads immutable inputs and creates a new object for each attempt.
// The controller publishes the successful attempt only after create returns.
type Store interface {
	io.Closer
	open(context.Context, string) (io.ReadCloser, int64, error)
	create(context.Context, string, io.Reader, int64) error
}

// The store uses a single conditional PUT, including for staged command output.
const MaxObjectSize int64 = 5 << 30

var ErrTooLarge = errors.New("unsupported object size")

// Processor returns a stream and its exact size. The handler closes both
// streams. A processor may also close the input to interrupt an outstanding GET.
type Processor func(context.Context, protocol.Task, io.ReadCloser, int64) (io.ReadCloser, int64, error)

func NewHandler(store Store, operation string, delay time.Duration) (http.Handler, error) {
	if operation != "uppercase" && operation != "copy" {
		return nil, errors.New("operation must be uppercase or copy")
	}
	if delay < 0 {
		return nil, errors.New("delay must be nonnegative")
	}
	return TaskHandler(WorkHandler(store, delay, func(ctx context.Context, _ protocol.Task, input io.ReadCloser, size int64) (io.ReadCloser, int64, error) {
		src := transform{ctx: ctx, reader: input, uppercase: operation == "uppercase"}
		return io.NopCloser(src), size, nil
	})), nil
}

// A canceled HTTP call can return to the supervisor before its process group
// exits. Count handlers until input, command, output and cleanup have finished.
func TaskHandler(work http.HandlerFunc) http.Handler {
	var mu sync.Mutex
	var fenced bool
	var active int
	mux := http.NewServeMux()
	mux.HandleFunc("GET /ready", func(w http.ResponseWriter, _ *http.Request) {
		mu.Lock()
		blocked := fenced
		mu.Unlock()
		if blocked {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		w.Header().Set(protocol.DrainHeader, "/drain")
	})
	mux.HandleFunc("POST /work", func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		if fenced {
			mu.Unlock()
			w.WriteHeader(http.StatusConflict)
			return
		}
		active++
		mu.Unlock()
		defer func() {
			mu.Lock()
			active--
			mu.Unlock()
		}()
		work(w, r)
	})
	mux.HandleFunc("POST /drain", func(w http.ResponseWriter, _ *http.Request) {
		mu.Lock()
		fenced = true
		count := active
		mu.Unlock()
		if count > 0 {
			w.WriteHeader(http.StatusConflict)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"fenced": true, "active": 0})
	})
	return mux
}

type inputStream struct {
	io.Reader
	close func() error
}

func (s inputStream) Close() error { return s.close() }

// WorkHandler validates a task, opens the input and creates the assigned
// object only after the processor has produced a valid result stream.
func WorkHandler(store Store, delay time.Duration, process Processor) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var task protocol.Task
		dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, protocol.MaxBody))
		dec.DisallowUnknownFields()
		if dec.Decode(&task) != nil || dec.Decode(new(any)) != io.EOF || !task.Valid() {
			http.Error(w, "invalid task", http.StatusBadRequest)
			return
		}

		ctx := r.Context()
		if delay > 0 {
			select {
			case <-time.After(delay):
			case <-ctx.Done():
				return
			}
		}

		readCtx, cancel := context.WithCancel(ctx)
		input, size, err := store.open(readCtx, task.Input)
		if err != nil {
			cancel()
			if errors.Is(err, fs.ErrNotExist) {
				http.Error(w, "input not found", http.StatusNotFound)
			} else {
				http.Error(w, "cannot open input", http.StatusBadGateway)
			}
			return
		}
		src := inputStream{input, sync.OnceValue(func() error {
			cancel()
			return input.Close()
		})}
		defer src.Close()
		if size < 0 || size > MaxObjectSize {
			http.Error(w, ErrTooLarge.Error(), http.StatusRequestEntityTooLarge)
			return
		}
		output, n, err := process(ctx, task, src, size)
		if err != nil {
			log.Printf("job %s attempt %s: %v", task.ID, task.Attempt, err)
			if errors.Is(err, ErrTooLarge) {
				http.Error(w, ErrTooLarge.Error(), http.StatusRequestEntityTooLarge)
			} else {
				http.Error(w, "processing failed", http.StatusInternalServerError)
			}
			return
		}
		defer output.Close()
		if n < 0 || n > MaxObjectSize {
			http.Error(w, ErrTooLarge.Error(), http.StatusRequestEntityTooLarge)
			return
		}
		if ctx.Err() != nil {
			http.Error(w, "task canceled", http.StatusRequestTimeout)
			return
		}
		err = store.create(ctx, task.Output, output, n)
		if errors.Is(err, fs.ErrExist) {
			http.Error(w, "output already exists", http.StatusConflict)
			return
		}
		if err != nil {
			http.Error(w, "cannot create output", http.StatusBadGateway)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(protocol.Result{Output: task.Output, Bytes: n})
	}
}

type transform struct {
	ctx       context.Context
	reader    io.Reader
	uppercase bool
}

func (t transform) Read(buf []byte) (int, error) {
	if err := t.ctx.Err(); err != nil {
		return 0, err
	}
	n, err := t.reader.Read(buf)
	if t.uppercase {
		for i, b := range buf[:n] {
			if b >= 'a' && b <= 'z' {
				buf[i] = b - 'a' + 'A'
			}
		}
	}
	return n, err
}
