// Package vmapi owns the optional VM management routes. The controller's
// authentication middleware covers these routes just like the job API.
package vmapi

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"time"

	"github.com/wals5/scaletozero/internal/protocol"
	"github.com/wals5/scaletozero/internal/vmruntime"
)

type Control interface {
	Inventory() []vmruntime.Info
	Resources(context.Context, string, string) (vmruntime.Resources, error)
	Resize(context.Context, string, string, vmruntime.Size) (vmruntime.Resources, error)
	Migrate(context.Context, string, string, string) error
}

func Routes(c Control) func(*http.ServeMux) {
	return func(m *http.ServeMux) {
		if provider, ok := c.(interface {
			TemplateStatus() vmruntime.TemplateStatus
		}); ok {
			m.HandleFunc("GET /v1/template", func(w http.ResponseWriter, r *http.Request) { respond(w, provider.TemplateStatus(), nil) })
		}
		m.HandleFunc("GET /v1/vms", func(w http.ResponseWriter, r *http.Request) {
			respond(w, c.Inventory(), nil)
		})
		m.HandleFunc("GET /v1/vms/{id}/resources", func(w http.ResponseWriter, r *http.Request) {
			uid := r.URL.Query().Get("uid")
			if !protocol.ValidID(uid) {
				http.Error(w, "uid required", 400)
				return
			}
			info, err := c.Resources(r.Context(), r.PathValue("id"), uid)
			respond(w, info, err)
		})
		m.HandleFunc("POST /v1/vms/{id}/resize", func(w http.ResponseWriter, r *http.Request) {
			var req struct {
				UID string `json:"uid"`
				vmruntime.Size
			}
			if !decode(w, r, &req) || !protocol.ValidID(req.UID) || req.CPUs <= 0 || req.MemoryMiB <= 0 {
				http.Error(w, "expected uid, cpus and memory_mib", 400)
				return
			}
			got, err := c.Resize(r.Context(), r.PathValue("id"), req.UID, req.Size)
			respond(w, got, err)
		})
		m.HandleFunc("POST /v1/vms/{id}/migrate", func(w http.ResponseWriter, r *http.Request) {
			var req struct {
				UID    string `json:"uid"`
				Target string `json:"target"`
			}
			if !decode(w, r, &req) || !protocol.ValidID(req.UID) || !protocol.ValidID(req.Target) {
				http.Error(w, "expected uid and target", 400)
				return
			}
			err := c.Migrate(r.Context(), r.PathValue("id"), req.UID, req.Target)
			respond(w, nil, err)
		})
	}
}

func decode(w http.ResponseWriter, r *http.Request, v any) bool {
	d := json.NewDecoder(http.MaxBytesReader(w, r.Body, 4096))
	d.DisallowUnknownFields()
	if d.Decode(v) != nil || d.Decode(new(any)) != io.EOF {
		return false
	}
	// Pre-copy and possible rollback can span multiple minutes.
	_ = http.NewResponseController(w).SetWriteDeadline(time.Now().Add(4 * time.Minute))
	return true
}

func respond(w http.ResponseWriter, v any, err error) {
	switch {
	case errors.Is(err, vmruntime.ErrMissing):
		http.Error(w, "worker not found", 404)
	case errors.Is(err, vmruntime.ErrTarget):
		http.Error(w, "invalid destination or resource bounds", 400)
	case errors.Is(err, vmruntime.ErrConflict):
		http.Error(w, err.Error(), 409)
	case errors.Is(err, context.DeadlineExceeded):
		http.Error(w, "operation timed out, inspect VM state", 504)
	case err != nil:
		slog.Warn("VM operation failed", "error", err)
		http.Error(w, "VM operation failed, inspect VM state", 502)
	case v == nil:
		w.WriteHeader(http.StatusNoContent)
	default:
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(v)
	}
}
