package api

import (
	"context"
	"net/http"
	"slices"

	"github.com/wals5/scaletozero/internal/pool"
	"github.com/wals5/scaletozero/internal/protocol"
	"github.com/wals5/scaletozero/internal/runtime"
)

// Recovery permits an operator to resolve an ambiguous HTTP job outcome.
// It may only unblock the normal drain of a previously observed worker.
// The supervisor makes the final check against current activity.
func Recovery(snapshot func() pool.Snapshot,
	listWorkers func(context.Context) ([]runtime.Instance, error),
	confirm func(context.Context, runtime.Instance) error,
) func(*http.ServeMux) {
	return func(mux *http.ServeMux) {
		mux.HandleFunc("POST /v1/workers/{id}/confirm-idle", func(w http.ResponseWriter, r *http.Request) {
			id := r.PathValue("id")
			if !protocol.ValidID(id) || !slices.Contains(snapshot().UnknownWorkers, id) {
				http.Error(w, "worker activity is not unknown", http.StatusConflict)
				return
			}
			list, err := listWorkers(r.Context())
			if err != nil {
				http.Error(w, "worker inventory unavailable", 503)
				return
			}
			for _, i := range list {
				if i.ID == id && !i.Maintenance && !i.Exited && !i.Deleting && i.URL != "" {
					if err := confirm(r.Context(), i); err != nil {
						http.Error(w, err.Error(), 409)
						return
					}
					w.WriteHeader(http.StatusNoContent)
					return
				}
			}
			http.Error(w, "worker unavailable", 409)
		})
	}
}
