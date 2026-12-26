// Package objectworker is an example synchronous engine. It never receives
// object contents, storage endpoints or credentials over the control API.
package objectworker

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"io/fs"
	"net/http"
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

func NewHandler(store Store, operation string, delay time.Duration) (http.Handler, error) {
	if operation != "uppercase" && operation != "copy" {
		return nil, errors.New("operation must be uppercase or copy")
	}
	if delay < 0 {
		return nil, errors.New("delay must be nonnegative")
	}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /ready", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	})
	mux.HandleFunc("POST /work", func(w http.ResponseWriter, r *http.Request) {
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

		input, size, err := store.open(ctx, task.Input)
		if errors.Is(err, fs.ErrNotExist) {
			http.Error(w, "input not found", http.StatusNotFound)
			return
		}
		if err != nil {
			http.Error(w, "cannot open input", http.StatusBadGateway)
			return
		}
		defer input.Close()
		// Both transforms preserve byte length. A single conditional S3 PUT
		// avoids buffering multipart uploads and caps the example at 5 GiB.
		if size < 0 || size > 5<<30 {
			http.Error(w, "unsupported object size", http.StatusRequestEntityTooLarge)
			return
		}
		src := transform{ctx: ctx, reader: input, uppercase: operation == "uppercase"}
		err = store.create(ctx, task.Output, src, size)
		if errors.Is(err, fs.ErrExist) {
			http.Error(w, "output already exists", http.StatusConflict)
			return
		}
		if err != nil {
			http.Error(w, "cannot create output", http.StatusBadGateway)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(protocol.Result{Output: task.Output, Bytes: size})
	})
	return mux, nil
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
