// Package api exposes durable job submission and the latest pool observation.
package api

import (
	"crypto/subtle"
	"encoding/json"
	"errors"
	"io"
	"net/http"

	"github.com/wals5/scaletozero/internal/jobs"
	"github.com/wals5/scaletozero/internal/pool"
	"github.com/wals5/scaletozero/internal/protocol"
)

func New(store *jobs.Store, snapshot func() pool.Snapshot, token string, routes ...func(*http.ServeMux)) http.Handler {
	mux := http.NewServeMux()
	for _, register := range routes {
		register(mux)
	}
	mux.HandleFunc("POST /v1/jobs", func(w http.ResponseWriter, r *http.Request) {
		var submission struct {
			ID    string `json:"id"`
			Input string `json:"input"`
		}
		dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, protocol.MaxBody))
		dec.DisallowUnknownFields()
		if dec.Decode(&submission) != nil || dec.Decode(new(any)) != io.EOF {
			http.Error(w, "expected one job descriptor", 400)
			return
		}
		job, created, err := store.Submit(submission.ID, submission.Input)
		switch {
		case errors.Is(err, jobs.ErrInvalid):
			http.Error(w, err.Error(), 400)
		case errors.Is(err, jobs.ErrConflict):
			http.Error(w, err.Error(), 409)
		case err != nil:
			http.Error(w, "cannot store job", 500)
		case created:
			w.Header().Set("Location", "/v1/jobs/"+job.ID)
			write(w, 202, job)
		default:
			write(w, 200, job)
		}
	})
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
	mux.HandleFunc("GET /v1/pool", func(w http.ResponseWriter, r *http.Request) {
		write(w, 200, snapshot())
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
