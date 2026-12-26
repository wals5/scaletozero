// Package api exposes durable job submission and the latest pool observation.
package api

import (
	"crypto/subtle"
	"encoding/json"
	"errors"
	"net/http"

	"github.com/wals5/scaletozero/internal/jobs"
	"github.com/wals5/scaletozero/internal/pool"
	"github.com/wals5/scaletozero/internal/protocol"
)

func New(store *jobs.Store, snapshot func() pool.Snapshot, token string, routes ...func(*http.ServeMux)) http.Handler {
	return WithInfo(store, snapshot, Info{}, token, routes...)
}

type Info struct {
	Endpoint    string `json:"endpoint,omitempty"`
	Name        string `json:"name,omitempty"`
	Runtime     string `json:"runtime,omitempty"`
	Adapter     string `json:"adapter,omitempty"`
	Revision    string `json:"revision"`
	MaxAttempts int    `json:"max_attempts"`
	MaxWorkers  int    `json:"max_workers"`
	WarmPool    int    `json:"warm_pool"`
}

type Pool struct {
	pool.Snapshot
	Info
}

func WithInfo(store *jobs.Store, snapshot func() pool.Snapshot, info Info, token string, routes ...func(*http.ServeMux)) http.Handler {
	if store != nil {
		info.Revision = store.Revision()
		info.MaxAttempts = store.MaxAttempts()
	}
	mux := http.NewServeMux()
	for _, register := range routes {
		register(mux)
	}
	if store == nil {
		unavailable := func(w http.ResponseWriter, _ *http.Request) {
			http.Error(w, "job operations are unavailable for service pools. Use the application endpoint", http.StatusConflict)
		}
		for _, path := range []string{"/v1/jobs", "/v1/jobs/", "/v1/events"} {
			mux.HandleFunc(path, unavailable)
		}
	} else {
		mux.HandleFunc("POST /v1/jobs", func(w http.ResponseWriter, r *http.Request) {
			var submission struct {
				ID    string `json:"id"`
				Input string `json:"input"`
			}
			if !descriptor(w, r, &submission) {
				return
			}
			if !protocol.ValidID(submission.ID) {
				http.Error(w, "id must be 1..64 letters, digits, underscores or hyphens, starting with a letter or digit", 400)
				return
			}
			if !protocol.ValidInput(submission.Input) {
				http.Error(w, "input must be a relative object key such as inputs/data.csv (omit bucket and s3://)", 400)
				return
			}
			job, created, err := store.Submit(submission.ID, submission.Input)
			submitResponse(w, job, created, err)
		})
		jobRoutes(mux, store)
		mux.HandleFunc("GET /v1/jobs/{id}", func(w http.ResponseWriter, r *http.Request) {
			job, err := store.Get(r.PathValue("id"))
			switch {
			case errors.Is(err, jobs.ErrMissing):
				http.Error(w, err.Error(), 404)
			case err != nil:
				http.Error(w, "cannot read job", 500)
			default:
				write(w, 200, job)
			}
		})
	}
	mux.HandleFunc("GET /v1/pool", func(w http.ResponseWriter, r *http.Request) {
		view := snapshot()
		if store != nil && view.Workers == 0 {
			counts, err := store.Counts()
			if err != nil {
				http.Error(w, "cannot check current queue", 500)
				return
			}
			view.Counts = counts
		}
		write(w, 200, Pool{view, info})
	})
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		if r.URL.Path == "/healthz" && r.Method == "GET" {
			w.WriteHeader(http.StatusOK)
			return
		}
		if token != "" && (len(r.Header.Values("Authorization")) != 1 || subtle.ConstantTimeCompare([]byte(r.Header.Get("Authorization")), []byte("Bearer "+token)) != 1) {
			http.Error(w, "unauthorized", 401)
			return
		}
		mux.ServeHTTP(w, r)
	})
}

func write(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}
