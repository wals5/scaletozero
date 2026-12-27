package commandadapter

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/wals5/scaletozero/internal/protocol"
	"github.com/wals5/scaletozero/internal/storage"
	"github.com/wals5/scaletozero/internal/storage/objecttask"
)

func newTask() protocol.Task {
	attempt := protocol.NewID()
	return protocol.Task{ID: "cmd", Attempt: attempt, Input: "inputs/in", Output: protocol.OutputKey("cmd", attempt)}
}

func work(h http.Handler, task protocol.Task) *httptest.ResponseRecorder {
	body, _ := json.Marshal(task)
	result := httptest.NewRecorder()
	h.ServeHTTP(result, httptest.NewRequest("POST", "/work", bytes.NewReader(body)))
	return result
}

func TestCommandLocal(t *testing.T) {
	dir := t.TempDir()
	t.Setenv("TMPDIR", t.TempDir())
	if err := os.Mkdir(filepath.Join(dir, "inputs"), 0700); err != nil {
		t.Fatal(err)
	}
	store, err := storage.Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	cmd := command{argv: []string{"/bin/cat"}, limit: 128 << 10}
	h := objecttask.New(store, 5*time.Second, cmd.process)
	if r := work(h, protocol.Task{}); r.Code != 400 {
		t.Fatal(r.Code)
	}
	if r := work(h, newTask()); r.Code != 404 {
		t.Fatal(r.Code)
	}
	t.Run("no scratch space", func(t *testing.T) {
		t.Setenv("TMPDIR", filepath.Join(dir, "unavailable"))
		task := newTask()
		if err := os.WriteFile(filepath.Join(dir, task.Input), []byte("input"), 0600); err != nil {
			t.Fatal(err)
		}
		if r := work(h, task); r.Code != 500 {
			t.Fatal("expected a retryable staging failure", r.Code)
		}
		if _, err := os.Stat(filepath.Join(dir, task.Output)); !os.IsNotExist(err) {
			t.Fatal("staging failure created an output", err)
		}
	})
	for _, n := range []int64{0, cmd.limit, cmd.limit + 1} {
		task := newTask()
		data := bytes.Repeat([]byte("x"), int(n))
		if err := os.WriteFile(filepath.Join(dir, task.Input), data, 0600); err != nil {
			t.Fatal(err)
		}
		r := work(h, task)
		got, err := os.ReadFile(filepath.Join(dir, task.Output))
		if n > cmd.limit {
			if r.Code != 413 || !os.IsNotExist(err) {
				t.Fatalf("oversize result: %d, %v", r.Code, err)
			}
			continue
		}
		var res protocol.Result
		if err != nil || !bytes.Equal(got, data) || r.Code != 200 || json.Unmarshal(r.Body.Bytes(), &res) != nil || res.Bytes != n || res.Output != task.Output {
			t.Fatalf("size %d: HTTP %d %+v, %v", n, r.Code, res, err)
		}
		if duplicate := work(h, task); duplicate.Code != 409 {
			t.Fatal("replaced existing output", duplicate.Code)
		}
	}
	if files, err := os.ReadDir(os.TempDir()); err != nil || len(files) != 0 {
		t.Fatal("temporary files left behind", files, err)
	}
}

func s3Fixture(t *testing.T, serve http.HandlerFunc, binary string) http.Handler {
	t.Helper()
	server := httptest.NewServer(serve)
	t.Cleanup(server.Close)
	t.Setenv("STZ_S3_ENDPOINT", server.URL)
	t.Setenv("STZ_S3_BUCKET", "command-tests")
	t.Setenv("AWS_ACCESS_KEY_ID", "example")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "example-secret")
	store, err := storage.Open("")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { store.Close() })
	cmd := command{argv: []string{binary}, limit: storage.MaxObjectSize}
	return objecttask.New(store, 5*time.Second, cmd.process)
}

func TestDrainDuringInput(t *testing.T) {
	task := newTask()
	entered, release := make(chan struct{}), make(chan struct{})
	var writes atomic.Int32
	h := s3Fixture(t, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("ETag", `"object"`)
		switch r.Method + " " + r.URL.Path {
		case "GET /command-tests/" + task.Input:
			close(entered)
			select {
			case <-release:
			case <-r.Context().Done():
				return
			}
			w.Header().Set("Last-Modified", time.Now().UTC().Format(http.TimeFormat))
			_, _ = io.WriteString(w, "input")
		case "PUT /command-tests/" + task.Output:
			var body io.Reader = r.Body
			if r.Header.Get("X-Amz-Decoded-Content-Length") != "" {
				body = httputil.NewChunkedReader(body)
			}
			got, err := io.ReadAll(body)
			if err != nil || string(got) != "input" || r.Header.Get("If-None-Match") != "*" || writes.Add(1) != 1 {
				t.Errorf("unexpected PUT body=%q err=%v", got, err)
			}
		default:
			t.Errorf("unexpected %s %s", r.Method, r.URL.Path)
			w.WriteHeader(400)
		}
	}, "/bin/cat")
	check := func(method, path string, code int) {
		t.Helper()
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest(method, path, nil))
		if w.Code != code || (path == "/drain" && code == 200 && strings.TrimSpace(w.Body.String()) != `{"active":0,"fenced":true}`) {
			t.Fatalf("%s: got %d %q", path, w.Code, w.Body.String())
		}
	}
	check("GET", "/ready", 200)
	done := make(chan *httptest.ResponseRecorder, 1)
	go func() { done <- work(h, task) }()
	select {
	case <-entered:
	case <-time.After(3 * time.Second):
		t.Fatal("missing GET")
	}
	check("POST", "/drain", 409)
	check("GET", "/ready", 503)
	if r := work(h, newTask()); r.Code != 409 {
		t.Fatal("accepted after drain", r.Code)
	}
	close(release)
	if r := <-done; r.Code != 200 || writes.Load() != 1 {
		t.Fatal(r.Code, r.Body.String())
	}
	check("POST", "/drain", 200)
	check("POST", "/drain", 200)
}

func TestInterruptedInput(t *testing.T) {
	for _, cmd := range []string{"/bin/false", "/bin/cat"} {
		t.Run(filepath.Base(cmd), func(t *testing.T) {
			h := s3Fixture(t, func(w http.ResponseWriter, r *http.Request) {
				if r.Method != "GET" {
					t.Error("published after failed command or truncated input")
					w.WriteHeader(500)
					return
				}
				w.Header().Set("Content-Length", "1000")
				w.Header().Set("Last-Modified", time.Now().UTC().Format(http.TimeFormat))
				_, _ = io.WriteString(w, "partial")
				w.(http.Flusher).Flush()
				if cmd == "/bin/false" {
					// An early exit must interrupt this GET without waiting
					// for the 5-second work deadline.
					select {
					case <-r.Context().Done():
					case <-time.After(3 * time.Second):
						t.Error("GET still open after failed command")
					}
				}
			}, cmd)
			if r := work(h, newTask()); r.Code != 500 {
				t.Fatal(r.Code, r.Body.String())
			}
		})
	}
}

func TestInvalidConfig(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		addr, root string
		cmd        []string
	}{
		{"invalid", "", []string{"/bin/cat"}},
		{"127.0.0.1:3001", "", nil},
		{"127.0.0.1:3001", "", []string{"/missing-command"}},
		{"127.0.0.1:3001", "/missing-root", []string{"/bin/cat"}},
	} {
		if err := Run(ctx, tc.addr, tc.root, tc.cmd, time.Second); err == nil {
			t.Fatal("unexpected success", tc)
		}
	}
}
