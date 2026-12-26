// Package proxy exposes a stable HTTP endpoint independent of worker lifetime.
package proxy

import (
	"context"
	"errors"
	"net/http"
	"net/url"
	"time"

	"github.com/wals5/scaletozero/internal/endpoint"
	"github.com/wals5/scaletozero/internal/proxy/relay"
)

// New borrows one slot for the entire exchange, including a streaming
// response. An idle client keep-alive connection does not hold a slot.
func New(provider endpoint.Provider, token string, timeout time.Duration) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !relay.Supported(w, r) {
			return
		}
		lease, err := provider.Acquire(r.Context())
		if err != nil {
			switch {
			case errors.Is(err, endpoint.ErrFull):
				http.Error(w, "endpoint queue full", http.StatusTooManyRequests)
			case errors.Is(err, context.DeadlineExceeded):
				http.Error(w, "timed out waiting for a ready worker", http.StatusGatewayTimeout)
			default:
				http.Error(w, "endpoint unavailable", http.StatusServiceUnavailable)
			}
			return
		}
		defer lease.Release()
		target, err := url.Parse(lease.URL)
		if err != nil || target.Scheme != "http" || target.Host == "" || lease.ID == "" || token == "" {
			http.Error(w, "invalid worker endpoint", http.StatusBadGateway)
			return
		}
		if r.Context().Err() != nil {
			return
		}
		relay.Forward(w, r, target.Host, lease.ID, token, timeout)
	})
}
