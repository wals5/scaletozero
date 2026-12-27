// Package objectworker is the example HTTP engine used by cmd/object-worker.
// Its copy and ASCII uppercase operations exercise the object task protocol.
package objectworker

import (
	"context"
	"errors"
	"io"
	"net/http"
	"time"

	"github.com/wals5/scaletozero/internal/protocol"
	"github.com/wals5/scaletozero/internal/storage"
	"github.com/wals5/scaletozero/internal/storage/objecttask"
)

func NewHandler(store storage.Store, operation string, delay time.Duration) (http.Handler, error) {
	if operation != "uppercase" && operation != "copy" {
		return nil, errors.New("operation must be uppercase or copy")
	}
	if delay < 0 {
		return nil, errors.New("delay must be nonnegative")
	}
	if delay > 0 {
		store = delayedStore{store, delay}
	}
	return objecttask.New(store, 0, func(ctx context.Context, _ protocol.Task, input io.ReadCloser, size int64) (io.ReadCloser, int64, error) {
		src := transform{ctx: ctx, reader: input, uppercase: operation == "uppercase"}
		return io.NopCloser(src), size, nil
	}), nil
}

// Simulate the whole attempt, including a failed or missing input.
// Keep this example-only delay outside the shared command adapter.
type delayedStore struct {
	storage.Store
	delay time.Duration
}

func (s delayedStore) OpenInput(ctx context.Context, key string) (io.ReadCloser, int64, error) {
	select {
	case <-ctx.Done():
		return nil, 0, ctx.Err()
	case <-time.After(s.delay):
		return s.Store.OpenInput(ctx, key)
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
