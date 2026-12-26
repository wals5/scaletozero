// Package relay implements the streaming HTTP hop shared by the controller
// and compute_ctl. Neither hop buffers a request body or retries a request.
package relay

import (
	"context"
	"errors"
	"net"
	"net/http"
	"net/http/httputil"
	"time"

	"github.com/wals5/scaletozero/internal/protocol"
)

// An upgrade or tunnel would outlive HTTP request accounting. Reject it
// before waking a worker, and also at the worker boundary.
func Supported(w http.ResponseWriter, r *http.Request) bool {
	if r.Method == http.MethodConnect || len(r.Header.Values("Upgrade")) != 0 {
		http.Error(w, "CONNECT and protocol upgrades are unsupported", http.StatusNotImplemented)
		return false
	}
	return true
}

// A fresh connection for each upstream hop prevents Transport's automatic
// replay on a stale pooled socket. Clients may still reuse their connections.
var transport = &http.Transport{
	DialContext:        (&net.Dialer{Timeout: 5 * time.Second}).DialContext,
	DisableKeepAlives:  true,
	DisableCompression: true,
}

var errAsync = errors.New("asynchronous HTTP 202 requires an adapter that waits for completion")

// Forward returns false when the engine failed to deliver a synchronous reply.
// A normal application response (even 4xx or 5xx) counts as completed.
func Forward(w http.ResponseWriter, r *http.Request, address, id, token string, timeout time.Duration) bool {
	// Cancellation alone cannot interrupt a blocked client upload or write.
	// Bound both directions from the time of admission, excluding queueing.
	ctx, cancel := context.WithTimeout(r.Context(), timeout)
	defer cancel()
	deadline, _ := ctx.Deadline()
	connection := http.NewResponseController(w)
	_ = connection.SetReadDeadline(deadline)
	_ = connection.SetWriteDeadline(deadline.Add(time.Second))

	ok := true
	p := httputil.ReverseProxy{
		Transport:     transport,
		FlushInterval: -1,
		Rewrite: func(pr *httputil.ProxyRequest) {
			u := pr.Out.URL
			u.Scheme, u.Host, u.User = "http", address, nil
			// Preserve Host, escaped path, repeated arguments and ordering.
			u.RawQuery = pr.In.URL.RawQuery
			h := pr.Out.Header
			h.Del(protocol.WorkerIDHeader)
			h.Del(protocol.ServiceHeader)
			if id != "" {
				h.Set(protocol.WorkerIDHeader, id)
				h.Set(protocol.ServiceHeader, token)
			}
		},
		ModifyResponse: func(res *http.Response) error {
			switch res.StatusCode {
			case http.StatusAccepted:
				return errAsync
			case http.StatusSwitchingProtocols:
				return errors.New("unsupported upstream protocol switch")
			}
			return nil
		},
		ErrorHandler: func(w http.ResponseWriter, _ *http.Request, err error) {
			ok = false
			if errors.Is(err, errAsync) {
				http.Error(w, err.Error(), http.StatusBadGateway)
				return
			}
			if errors.Is(err, context.DeadlineExceeded) {
				http.Error(w, "upstream request timed out", http.StatusGatewayTimeout)
			} else {
				http.Error(w, "upstream connection failed", http.StatusBadGateway)
			}
		},
	}
	p.ServeHTTP(w, r.WithContext(ctx))
	return ok
}
