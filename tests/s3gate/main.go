// s3gate runs beside MinIO in the disposable kind cluster. It pauses named
// uploads at deterministic boundaries without changing the engine image.
package main

import (
	"errors"
	"io"
	"log"
	"net/http"
	"net/http/httputil"
	"strings"
	"sync"
	"time"
)

type gate struct {
	first, arrived, released sync.Once
	attempt                  string
	ready, resume            chan struct{}
}

func (g *gate) wait(r *http.Request) error {
	g.arrived.Do(func() { close(g.ready) })
	select {
	case <-g.resume:
		return nil
	case <-r.Context().Done():
		return r.Context().Err()
	case <-time.After(3 * time.Minute):
		return errors.New("test did not release the S3 request")
	}
}

func handlers(backend string) (data, control http.Handler) {
	gates := map[string]*gate{}
	for _, id := range []string{"a", "b", "evict", "replacement", "restart", "fault"} {
		gates[id] = &gate{ready: make(chan struct{}), resume: make(chan struct{})}
	}
	// A new attempt can finish while the first is still blocked. An SDK
	// retry of the same attempt continues to see the same fault.
	match := func(r *http.Request) (string, *gate) {
		path := strings.Split(r.URL.Path, "/")
		if r.Method != http.MethodPut || len(path) != 6 || path[2] != "results" {
			return "", nil
		}
		id, attempt := path[3], path[4]
		if g := gates[id]; g != nil {
			g.first.Do(func() { g.attempt = attempt })
			if g.attempt == attempt {
				return id, g
			}
			if id == "evict" {
				replacement := gates["replacement"]
				replacement.first.Do(func() { replacement.attempt = attempt })
				return "replacement", replacement
			}
		}
		return "", nil
	}

	proxy := &httputil.ReverseProxy{
		Director: func(r *http.Request) {
			// Forward the original signed Host header unchanged.
			r.URL.Scheme, r.URL.Host = "http", backend
		},
		Transport: &http.Transport{ResponseHeaderTimeout: 30 * time.Second},
		ModifyResponse: func(resp *http.Response) error {
			if _, g := match(resp.Request); g != nil && resp.StatusCode == http.StatusOK {
				// The object exists, but the worker cannot acknowledge its result yet.
				return g.wait(resp.Request)
			}
			return nil
		},
	}
	data = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		id, g := match(r)
		switch id {
		case "evict":
			// Read only the start of this PUT. The test evicts the worker
			// before the store can receive a complete object.
			if _, err := io.CopyN(io.Discard, r.Body, 1024); err == nil {
				_ = g.wait(r)
			}
			http.Error(w, "interrupted upload", http.StatusServiceUnavailable)
		case "fault":
			// Prevent an SDK-level retry so that the controller must retry.
			_, _ = io.Copy(io.Discard, r.Body)
			w.Header().Set("Content-Type", "application/xml")
			w.WriteHeader(http.StatusForbidden)
			_, _ = io.WriteString(w, "<Error><Code>AccessDenied</Code></Error>")
		default:
			proxy.ServeHTTP(w, r)
		}
	})
	mux := http.NewServeMux()
	mux.HandleFunc("GET /wait/{id}", func(w http.ResponseWriter, r *http.Request) {
		g := gates[r.PathValue("id")]
		if g == nil {
			http.NotFound(w, r)
			return
		}
		select {
		case <-g.ready:
			_, _ = io.WriteString(w, g.attempt)
		case <-r.Context().Done():
		case <-time.After(90 * time.Second):
			http.Error(w, "no upload reached the gate", http.StatusGatewayTimeout)
		}
	})
	mux.HandleFunc("POST /release/{id}", func(w http.ResponseWriter, r *http.Request) {
		g := gates[r.PathValue("id")]
		if g == nil {
			http.NotFound(w, r)
			return
		}
		g.released.Do(func() { close(g.resume) })
		w.WriteHeader(http.StatusNoContent)
	})
	return data, mux
}

func main() {
	data, control := handlers("127.0.0.1:9000")
	// Only kubectl port-forward needs the control port.
	go func() { log.Fatal(http.ListenAndServe("127.0.0.1:9011", control)) }()
	log.Fatal(http.ListenAndServe(":9010", data))
}
