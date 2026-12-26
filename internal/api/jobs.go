package api

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"

	"github.com/wals5/scaletozero/internal/jobs"
	"github.com/wals5/scaletozero/internal/protocol"
)

func jobRoutes(mux *http.ServeMux, s *jobs.Store) {
	mux.HandleFunc("GET /v1/jobs", func(w http.ResponseWriter, r *http.Request) {
		limit, ok := pageSize(w, r)
		if !ok {
			return
		}
		after := r.URL.Query().Get("after")
		if after != "" && !protocol.ValidID(after) {
			http.Error(w, "after must be a job ID", 400)
			return
		}
		list, next, err := s.List(after, limit)
		if err != nil {
			jobError(w, err)
			return
		}
		write(w, 200, map[string]any{"jobs": list, "next": next})
	})
	mux.HandleFunc("GET /v1/events", func(w http.ResponseWriter, r *http.Request) {
		limit, ok := pageSize(w, r)
		if !ok {
			return
		}
		events, err := s.Events(r.URL.Query().Get("job"), limit)
		if err != nil {
			jobError(w, err)
			return
		}
		write(w, 200, events)
	})
	mux.HandleFunc("POST /v1/jobs/{id}/cancel", func(w http.ResponseWriter, r *http.Request) {
		if r.ContentLength != 0 {
			http.Error(w, "cancel does not accept a body", 400)
			return
		}
		j, err := s.Cancel(r.PathValue("id"))
		if err != nil {
			jobError(w, err)
			return
		}
		write(w, 200, j)
	})
	mux.HandleFunc("POST /v1/jobs/{id}/retry", func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			ID string `json:"id"`
		}
		if !descriptor(w, r, &body) {
			return
		}
		if !protocol.ValidID(body.ID) || r.PathValue("id") == body.ID {
			http.Error(w, "retry requires a different, valid id", 400)
			return
		}
		job, created, err := s.Retry(r.PathValue("id"), body.ID)
		submitResponse(w, job, created, err)
	})
}
func pageSize(w http.ResponseWriter, r *http.Request) (int, bool) {
	raw := r.URL.Query().Get("limit")
	if raw == "" {
		return 50, true
	}
	n, err := strconv.Atoi(raw)
	if err != nil || n < 1 || n > 500 {
		http.Error(w, "limit must be 1..500", 400)
		return 0, false
	}
	return n, true
}
func descriptor(w http.ResponseWriter, r *http.Request, out any) bool {
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, protocol.MaxBody))
	dec.DisallowUnknownFields()
	if err := dec.Decode(out); err != nil {
		http.Error(w, fmt.Sprintf("invalid job descriptor: %v", err), 400)
		return false
	}
	if dec.Decode(new(any)) != io.EOF {
		http.Error(w, "expected one job descriptor", 400)
		return false
	}
	return true
}
func jobError(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, jobs.ErrInvalid):
		http.Error(w, err.Error(), 400)
	case errors.Is(err, jobs.ErrConflict), errors.Is(err, jobs.ErrState):
		http.Error(w, err.Error(), 409)
	case errors.Is(err, jobs.ErrMissing):
		http.Error(w, err.Error(), 404)
	default:
		http.Error(w, "job database unavailable", 500)
	}
}
func submitResponse(w http.ResponseWriter, j jobs.Job, created bool, err error) {
	if err != nil {
		jobError(w, err)
		return
	}
	code := 200
	if created {
		code = 202
		w.Header().Set("Location", "/v1/jobs/"+j.ID)
	}
	write(w, code, j)
}
