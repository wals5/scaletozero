package main

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/wals5/scaletozero/internal/objectworker"
	"github.com/wals5/scaletozero/internal/protocol"
	"github.com/wals5/scaletozero/internal/storage"
)

func TestUploadBarriers(t *testing.T) {
	input := bytes.Repeat([]byte("kind worker\n"), 4096)
	var written atomic.Int32
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !strings.HasPrefix(r.Header.Get("Authorization"), "AWS4-HMAC-SHA256 ") {
			t.Error("lost the signed request")
		}
		w.Header().Set("ETag", `"abc"`)
		if r.Method == "GET" {
			w.Header().Set("Content-Length", strconv.Itoa(len(input)))
			w.Header().Set("Last-Modified", time.Now().UTC().Format(http.TimeFormat))
			_, _ = w.Write(input)
			return
		}
		if r.Method != "PUT" || r.Header.Get("If-None-Match") != "*" {
			t.Error("expected a conditional PUT")
		}
		var src io.Reader = r.Body
		if r.Header.Get("X-Amz-Decoded-Content-Length") != "" {
			src = httputil.NewChunkedReader(src)
		}
		b, err := io.ReadAll(src)
		if err != nil || !bytes.Equal(b, bytes.ToUpper(input)) {
			t.Errorf("bad object body: %d bytes, %v", len(b), err)
		}
		written.Add(1)
	}))
	defer backend.Close()
	data, control := handlers(backend.Listener.Addr().String())
	s3 := httptest.NewServer(data)
	defer s3.Close()
	admin := httptest.NewServer(control)
	defer admin.Close()
	h := &http.Client{Timeout: 5 * time.Second}
	post := func(path string) {
		t.Helper()
		resp, err := h.Post(admin.URL+path, "", nil)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if resp.StatusCode != 204 {
			t.Fatal(resp.Status)
		}
	}
	wait := func(id, key string) {
		t.Helper()
		resp, err := h.Get(admin.URL + "/wait/" + id)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		txt, err := io.ReadAll(resp.Body)
		if err != nil || resp.StatusCode != 200 || string(txt) != key {
			t.Fatalf("unexpected gate %s %q %v", resp.Status, txt, err)
		}
	}
	store, err := storage.OpenS3(storage.S3Config{Endpoint: s3.URL, Bucket: "stz-tests", AccessKey: "test", SecretKey: "test"})
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	engine, err := objectworker.NewHandler(store, "uppercase", 0)
	if err != nil {
		t.Fatal(err)
	}
	run := func(id, attempt string) int {
		ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
		defer cancel()
		task := protocol.Task{ID: id, Attempt: attempt, Input: "inputs/data", Output: protocol.OutputKey(id, attempt)}
		body, _ := json.Marshal(task)
		req := httptest.NewRequestWithContext(ctx, "POST", "/work", bytes.NewReader(body))
		out := httptest.NewRecorder()
		engine.ServeHTTP(out, req)
		return out.Code
	}
	first, second := protocol.NewID(), protocol.NewID()
	done := make(chan int, 1)
	go func() { done <- run("restart", first) }()
	defer post("/release/restart")
	wait("restart", first)
	select {
	case <-done:
		t.Fatal("acknowledged a held response")
	default:
	}
	if written.Load() != 1 || run("restart", second) != 200 {
		t.Fatal("new attempt did not bypass old gate")
	}
	post("/release/restart")
	if <-done != 200 || run("fault", first) != 502 || run("fault", second) != 200 {
		t.Fatal("unexpected retry behavior")
	}

	go func() {
		req, err := http.NewRequest("PUT", s3.URL+"/stz-tests/"+protocol.OutputKey("evict", first), bytes.NewReader(input))
		if err != nil {
			done <- 0
			return
		}
		resp, err := h.Do(req)
		if err != nil {
			done <- 0
			return
		}
		resp.Body.Close()
		done <- resp.StatusCode
	}()
	defer post("/release/evict")
	wait("evict", first)
	post("/release/evict")
	if <-done != 503 || written.Load() != 3 {
		t.Fatal("interrupted upload reached storage")
	}
	go func() { done <- run("evict", second) }()
	defer post("/release/replacement")
	wait("replacement", second)
	post("/release/replacement")
	if <-done != 200 || written.Load() != 4 {
		t.Fatal("replacement did not publish its own object")
	}
}
