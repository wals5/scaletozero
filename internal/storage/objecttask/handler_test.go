package objecttask

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/wals5/scaletozero/internal/protocol"
	"github.com/wals5/scaletozero/internal/storage"
)

func TestResultPublication(t *testing.T) {
	dir := t.TempDir()
	if err := os.Mkdir(filepath.Join(dir, "inputs"), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "inputs/in"), nil, 0600); err != nil {
		t.Fatal(err)
	}
	store, err := storage.Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	for _, tc := range []struct {
		name   string
		size   int64
		expire bool
		code   int
	}{
		{"unknown size", -1, false, http.StatusRequestEntityTooLarge},
		{"oversized", storage.MaxObjectSize + 1, false, http.StatusRequestEntityTooLarge},
		{"expired", 0, true, http.StatusRequestTimeout},
		{"empty", 0, false, http.StatusOK},
	} {
		t.Run(tc.name, func(t *testing.T) {
			task := protocol.Task{ID: "job", Input: "inputs/in", Attempt: protocol.NewID()}
			task.Output = protocol.OutputKey(task.ID, task.Attempt)
			body, _ := json.Marshal(task)
			var timeout time.Duration
			if tc.expire {
				timeout = time.Millisecond
			}
			h := New(store, timeout, func(ctx context.Context, _ protocol.Task, in io.ReadCloser, _ int64) (io.ReadCloser, int64, error) {
				if tc.expire {
					if _, ok := ctx.Deadline(); !ok {
						t.Fatal("missing work deadline")
					}
					<-ctx.Done()
				}
				return in, tc.size, nil
			})
			w := httptest.NewRecorder()
			h.ServeHTTP(w, httptest.NewRequest("POST", "/work", bytes.NewReader(body)))
			if w.Code != tc.code {
				t.Fatalf("got %d: %s", w.Code, w.Body.String())
			}
			_, err := os.Stat(filepath.Join(dir, task.Output))
			if tc.code != http.StatusOK {
				if !os.IsNotExist(err) {
					t.Fatalf("failed task created output: %v", err)
				}
				return
			}
			var reply protocol.WorkResponse
			if err != nil || json.Unmarshal(w.Body.Bytes(), &reply) != nil || reply.Output != task.Output || reply.Bytes == nil || *reply.Bytes != 0 {
				t.Fatalf("missing empty output: %s, %v", w.Body.String(), err)
			}
		})
	}
}

type heldOutput struct {
	storage.Store
	started, release chan struct{}
}

func (s heldOutput) CreateOutput(ctx context.Context, key string, src io.Reader, size int64) error {
	close(s.started)
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-s.release:
		return s.Store.CreateOutput(ctx, key, src, size)
	}
}

func TestDrainWaitsForPublication(t *testing.T) {
	dir := t.TempDir()
	if err := os.Mkdir(filepath.Join(dir, "inputs"), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "inputs/in"), []byte("answer"), 0600); err != nil {
		t.Fatal(err)
	}
	store, err := storage.Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	gate := heldOutput{store, make(chan struct{}), make(chan struct{})}
	h := New(gate, 5*time.Second, func(_ context.Context, _ protocol.Task, in io.ReadCloser, n int64) (io.ReadCloser, int64, error) {
		return in, n, nil
	})
	task := protocol.Task{ID: "task", Input: "inputs/in", Attempt: protocol.NewID()}
	task.Output = protocol.OutputKey(task.ID, task.Attempt)
	body, _ := json.Marshal(task)
	call := func(path string) int {
		method := http.MethodPost
		if path == "/ready" {
			method = http.MethodGet
		}
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequestWithContext(t.Context(), method, path, bytes.NewReader(body)))
		return w.Code
	}
	if got := call("/ready"); got != 200 {
		t.Fatal(got)
	}
	done := make(chan int, 1)
	go func() { done <- call("/work") }()
	select {
	case <-gate.started:
	case code := <-done:
		t.Fatal("upload never started", code)
	case <-time.After(time.Second):
		t.Fatal("missing upload")
	}
	if call("/drain") != 409 || call("/ready") != 503 || call("/work") != 409 {
		t.Error("drain did not fence new work while upload pending")
	}
	close(gate.release)
	if got := <-done; got != 200 {
		t.Fatal(got)
	}
	data, err := os.ReadFile(filepath.Join(dir, task.Output))
	if err != nil || string(data) != "answer" || call("/drain") != 200 || call("/drain") != 200 {
		t.Fatal("drain did not converge after publication", err)
	}
}
