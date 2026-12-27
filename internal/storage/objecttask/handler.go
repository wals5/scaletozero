// Package objecttask handles synchronous HTTP tasks that transform one input
// object into one result object.
package objecttask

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
	"github.com/wals5/scaletozero/internal/storage"
)

// Processor returns a stream and its exact size. The handler closes both
// streams. A processor may also close the input to interrupt an outstanding GET.
type Processor func(context.Context, protocol.Task, io.ReadCloser, int64) (io.ReadCloser, int64, error)

// New exposes ready, work and drain endpoints for a synchronous processor.
// A positive timeout covers input, processing and output.
//
// A canceled HTTP call can return to the supervisor while work continues.
// Keep the task active through output publication and cleanup.
func New(store storage.Store, timeout time.Duration, process Processor) http.Handler {
	work := workHandler(store, timeout, process)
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

// workHandler validates a task, opens the input and creates the assigned
// object only after the processor has produced a valid result stream.
func workHandler(store storage.Store, timeout time.Duration, process Processor) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var task protocol.Task
		dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, protocol.MaxBody))
		dec.DisallowUnknownFields()
		if dec.Decode(&task) != nil || dec.Decode(new(any)) != io.EOF || !task.Valid() {
			http.Error(w, "invalid task", http.StatusBadRequest)
			return
		}

		ctx := r.Context()
		if timeout > 0 {
			var cancel context.CancelFunc
			ctx, cancel = context.WithTimeout(ctx, timeout)
			defer cancel()
		}

		readCtx, cancel := context.WithCancel(ctx)
		input, size, err := store.OpenInput(readCtx, task.Input)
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
		if size < 0 || size > storage.MaxObjectSize {
			http.Error(w, storage.ErrTooLarge.Error(), http.StatusRequestEntityTooLarge)
			return
		}
		output, n, err := process(ctx, task, src, size)
		if err != nil {
			log.Printf("job %s attempt %s: %v", task.ID, task.Attempt, err)
			if errors.Is(err, storage.ErrTooLarge) {
				http.Error(w, storage.ErrTooLarge.Error(), http.StatusRequestEntityTooLarge)
			} else {
				http.Error(w, "processing failed", http.StatusInternalServerError)
			}
			return
		}
		defer output.Close()
		if n < 0 || n > storage.MaxObjectSize {
			http.Error(w, storage.ErrTooLarge.Error(), http.StatusRequestEntityTooLarge)
			return
		}
		if ctx.Err() != nil {
			http.Error(w, "task canceled", http.StatusRequestTimeout)
			return
		}
		err = store.CreateOutput(ctx, task.Output, output, n)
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
