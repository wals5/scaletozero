package objectworker

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/wals5/scaletozero/internal/protocol"
)

func example() protocol.Task {
	const id, attempt = "job-1", "0123456789abcdef01234567"
	return protocol.Task{ID: id, Attempt: attempt, Input: "inputs/a/data", Output: protocol.OutputKey(id, attempt)}
}

func localFixture(t *testing.T, data string) (Store, string) {
	t.Helper()
	dir := t.TempDir()
	name := filepath.Join(dir, example().Input)
	if err := os.MkdirAll(filepath.Dir(name), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(name, []byte(data), 0600); err != nil {
		t.Fatal(err)
	}
	store, err := OpenLocal(dir)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { store.Close() })
	return store, dir
}

func request(handler http.Handler, body string) *httptest.ResponseRecorder {
	w := httptest.NewRecorder()
	handler.ServeHTTP(w, httptest.NewRequest("POST", "/work", strings.NewReader(body)))
	return w
}

func encode(task protocol.Task) string {
	b, _ := json.Marshal(task)
	return string(b)
}

func TestLocalTransform(t *testing.T) {
	data := strings.Repeat("abcZ.Å\x00\n", 20000)
	for op, want := range map[string]string{"copy": data, "uppercase": strings.Repeat("ABCZ.Å\x00\n", 20000)} {
		t.Run(op, func(t *testing.T) {
			store, dir := localFixture(t, data)
			handler, err := NewHandler(store, op, 0)
			if err != nil {
				t.Fatal(err)
			}
			ready := httptest.NewRecorder()
			handler.ServeHTTP(ready, httptest.NewRequest("GET", "/ready", nil))
			if ready.Code != 200 {
				t.Fatalf("ready returned %d", ready.Code)
			}
			task := example()
			w := request(handler, encode(task))
			var result protocol.Result
			if w.Code != 200 || json.NewDecoder(w.Body).Decode(&result) != nil ||
				result.Output != task.Output || result.Bytes != int64(len(data)) {
				t.Fatalf("work returned %d, %+v", w.Code, result)
			}
			if got := request(handler, encode(task)).Code; got != 409 {
				t.Fatalf("duplicate attempt returned %d", got)
			}
			for key, expected := range map[string]string{task.Output: want, task.Input: data} {
				buf, err := os.ReadFile(filepath.Join(dir, key))
				if err != nil || string(buf) != expected {
					t.Fatalf("wrong contents for %s, err %v", key, err)
				}
			}
		})
	}
}

func TestInvalidTasks(t *testing.T) {
	store, dir := localFixture(t, "source")
	handler, err := NewHandler(store, "copy", 0)
	if err != nil {
		t.Fatal(err)
	}
	task := example()
	body := encode(task)
	for _, invalid := range []string{
		"{", "{}", body + "{}", body + strings.Repeat(" ", protocol.MaxBody),
		strings.Replace(body, "{", "{\"url\":\"http://remote/\",", 1),
		strings.Replace(body, task.Input, "inputs/../other", 1),
		strings.Replace(body, task.Input, "/absolute", 1),
		strings.Replace(body, task.Input, "s3://other-bucket/inputs/object", 1),
		strings.Replace(body, task.Output, "inputs/a/data", 1),
		strings.Replace(body, task.Output, "results/other/"+task.Attempt+"/data", 1),
		strings.ReplaceAll(body, task.ID, "../other"),
		strings.ReplaceAll(body, task.Attempt, "bad"),
	} {
		if got := request(handler, invalid).Code; got != 400 {
			t.Errorf("invalid body %.200q returned %d", invalid, got)
		}
	}
	task.Input = "inputs/missing"
	if got := request(handler, encode(task)).Code; got != 404 {
		t.Fatalf("missing input returned %d", got)
	}
	if _, err := os.Stat(filepath.Join(dir, "results")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("unexpected results directory: %v", err)
	}
}

func TestLocalSymlinks(t *testing.T) {
	store, dir := localFixture(t, "source")
	handler, err := NewHandler(store, "copy", 0)
	if err != nil {
		t.Fatal(err)
	}
	task := example()
	if err := os.WriteFile(filepath.Join(dir, "secret"), []byte("private"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink("../secret", filepath.Join(dir, "inputs", "link")); err != nil {
		t.Fatal(err)
	}
	task.Input = "inputs/link"
	if got := request(handler, encode(task)).Code; got != 502 {
		t.Fatalf("input symlink returned %d", got)
	}

	if err := os.Symlink("inputs", filepath.Join(dir, "results")); err != nil {
		t.Fatal(err)
	}
	if got := request(handler, encode(example())).Code; got != 502 {
		t.Fatalf("result symlink returned %d", got)
	}
	if _, err := os.Stat(filepath.Join(dir, "inputs", task.ID)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("unexpected write to inputs: %v", err)
	}
}

func TestLocalCreateFailureRemovesPartialOutput(t *testing.T) {
	store, dir := localFixture(t, "")
	output := example().Output
	if err := store.create(t.Context(), output, strings.NewReader("short"), 10); !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatalf("truncated data returned %v", err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err := store.create(ctx, output, transform{ctx: ctx, reader: strings.NewReader("x")}, 1); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled create returned %v", err)
	}
	if _, err := os.Stat(filepath.Join(dir, output)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("unexpected partial output: %v", err)
	}
}

func TestDelayCancellationAndConfig(t *testing.T) {
	store, dir := localFixture(t, "")
	if _, err := NewHandler(store, "copy", -1); err == nil {
		t.Fatal("negative delay accepted")
	}
	if _, err := NewHandler(store, "unknown", 0); err == nil {
		t.Fatal("unknown operation accepted")
	}
	handler, err := NewHandler(store, "copy", time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	r := httptest.NewRequestWithContext(ctx, "POST", "/work", strings.NewReader(encode(example())))
	handler.ServeHTTP(httptest.NewRecorder(), r)
	if _, err := os.Stat(filepath.Join(dir, "results")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("canceled task created output: %v", err)
	}
}

func TestLocalConcurrentAttempt(t *testing.T) {
	store, dir := localFixture(t, "")
	handler, err := NewHandler(store, "copy", 0)
	if err != nil {
		t.Fatal(err)
	}
	results := make(chan int, 2)
	body := encode(example())
	for range 2 {
		go func() { results <- request(handler, body).Code }()
	}
	a, b := <-results, <-results
	if min(a, b) != 200 || max(a, b) != 409 {
		t.Fatalf("concurrent creates returned %d and %d", a, b)
	}
	if info, err := os.Stat(filepath.Join(dir, example().Output)); err != nil || info.Size() != 0 {
		t.Fatalf("expected an empty object: %v, %v", info, err)
	}
}
