package objectworker

import (
	"io"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func s3Handler(t *testing.T, endpoint string) http.Handler {
	t.Helper()
	store, err := OpenS3(S3Config{Endpoint: endpoint, Bucket: "test-bucket", AccessKey: "test", SecretKey: "test"})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { store.Close() })
	handler, err := NewHandler(store, "uppercase", 0)
	if err != nil {
		t.Fatal(err)
	}
	return handler
}

func uploadBody(r *http.Request) io.Reader {
	if r.Header.Get("X-Amz-Decoded-Content-Length") != "" {
		return httputil.NewChunkedReader(r.Body)
	}
	return r.Body
}

func TestS3Transform(t *testing.T) {
	task := example()
	var writes atomic.Int32
	bucket := "/test-bucket/"
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !strings.HasPrefix(r.Header.Get("Authorization"), "AWS4-HMAC-SHA256 ") {
			t.Error("expected a signed request")
		}
		switch r.Method + " " + r.URL.Path {
		case "GET " + bucket + task.Input:
			w.Header().Set("Last-Modified", time.Now().UTC().Format(http.TimeFormat))
			w.Header().Set("ETag", "\"abc\"")
			_, _ = io.WriteString(w, "object")
		case "GET " + bucket + "inputs/oversize":
			w.Header().Set("Content-Length", strconv.FormatInt(5<<30+1, 10))
			w.Header().Set("Last-Modified", time.Now().UTC().Format(http.TimeFormat))
			w.WriteHeader(200)
		case "GET " + bucket + "inputs/missing":
			w.WriteHeader(404)
			_, _ = io.WriteString(w, "<Error><Code>NoSuchKey</Code></Error>")
		case "PUT " + bucket + task.Output:
			if r.Header.Get("If-None-Match") != "*" {
				t.Error("output must be create-only")
			}
			data, err := io.ReadAll(uploadBody(r))
			if err != nil || string(data) != "OBJECT" {
				t.Errorf("unexpected output %q: %v", data, err)
			}
			if writes.Add(1) > 1 {
				w.WriteHeader(412)
				_, _ = io.WriteString(w, "<Error><Code>PreconditionFailed</Code></Error>")
				return
			}
			w.Header().Set("ETag", "\"def\"")
		default:
			t.Errorf("unexpected S3 request %s %s", r.Method, r.URL)
			w.WriteHeader(400)
		}
	}))
	defer server.Close()

	handler := s3Handler(t, server.URL)
	for _, test := range []struct {
		input  string
		status int
	}{{task.Input, 200}, {task.Input, 409}, {"inputs/missing", 404}, {"inputs/oversize", 413}} {
		work := task
		work.Input = test.input
		w := request(handler, encode(work))
		if w.Code != test.status {
			t.Fatalf("expected %d, got %d: %s", test.status, w.Code, w.Body.String())
		}
	}
	if writes.Load() != 2 {
		t.Fatalf("expected two PUTs, got %d", writes.Load())
	}
}

func TestInvalidS3Config(t *testing.T) {
	for _, endpoint := range []string{"", "ftp://example.com", "http://:80", "http://user:pass@localhost", "https://example.com/path", "http://localhost?param"} {
		if _, err := OpenS3(S3Config{Endpoint: endpoint, Bucket: "test-bucket", AccessKey: "test", SecretKey: "test"}); err == nil {
			t.Errorf("invalid endpoint accepted: %q", endpoint)
		}
	}
	if _, err := OpenS3(S3Config{Endpoint: "https://example.com", Bucket: "../bad", AccessKey: "test", SecretKey: "test"}); err == nil {
		t.Fatal("invalid bucket accepted")
	}
	if _, err := OpenS3(S3Config{Endpoint: "https://example.com", Bucket: "test-bucket"}); err == nil {
		t.Fatal("missing credentials accepted")
	}
}

// Withhold the rest of a >16 MiB input until the PUT consumes the first byte.
// An SDK change that precomputes Content-MD5 or buffers a multipart upload
// would deadlock here until the timeout.
func TestS3StreamsBeforeInputEOF(t *testing.T) {
	const size = 17 << 20
	started := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.Method {
		case "GET":
			w.Header().Set("Content-Length", strconv.Itoa(size))
			w.Header().Set("Last-Modified", time.Now().UTC().Format(http.TimeFormat))
			chunk := make([]byte, 128<<10)
			_, _ = w.Write(chunk)
			select {
			case <-started:
			case <-time.After(5 * time.Second):
				t.Error("PUT did not start before input EOF")
				return
			}
			for i := len(chunk); i < size; i += len(chunk) {
				_, _ = w.Write(chunk)
			}
		case "PUT":
			if r.Header.Get("If-None-Match") != "*" || r.Header.Get("Content-MD5") != "" {
				t.Error("expected a single conditional streaming PUT")
			}
			body := uploadBody(r)
			if _, err := io.CopyN(io.Discard, body, 1); err != nil {
				t.Error(err)
			}
			close(started)
			if n, err := io.Copy(io.Discard, body); err != nil || n != size-1 {
				t.Errorf("remaining bytes: %d, %v", n, err)
			}
		default:
			t.Errorf("unexpected %s request", r.Method)
			w.WriteHeader(400)
		}
	}))
	defer server.Close()
	handler := s3Handler(t, server.URL)
	if w := request(handler, encode(example())); w.Code != 200 {
		t.Fatalf("work failed: %d, %s", w.Code, w.Body.String())
	}
}

func TestS3FailureReturnsToController(t *testing.T) {
	for _, fail := range []string{"GET", "PUT"} {
		t.Run(fail, func(t *testing.T) {
			var requests atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method == "GET" && fail == "PUT" {
					w.Header().Set("Last-Modified", time.Now().UTC().Format(http.TimeFormat))
					_, _ = io.WriteString(w, "input")
					return
				}
				if r.Method != fail || requests.Add(1) != 1 {
					t.Errorf("unexpected S3 request %s %s", r.Method, r.URL.Path)
					w.WriteHeader(http.StatusBadRequest)
					return
				}
				if fail == "PUT" {
					data, err := io.ReadAll(uploadBody(r))
					if err != nil || string(data) != "INPUT" {
						t.Errorf("unexpected upload %q: %v", data, err)
					}
				}
				w.WriteHeader(http.StatusServiceUnavailable)
				_, _ = io.WriteString(w, "<Error><Code>ServiceUnavailable</Code></Error>")
			}))
			defer server.Close()
			w := request(s3Handler(t, server.URL), encode(example()))
			if w.Code != http.StatusBadGateway || requests.Load() != 1 {
				t.Fatalf("want one failed %s and a retryable response, got %d requests and HTTP %d", fail, requests.Load(), w.Code)
			}
		})
	}
}
