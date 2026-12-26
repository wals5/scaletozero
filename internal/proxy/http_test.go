package proxy

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/wals5/scaletozero/internal/endpoint"
)

type provider func(context.Context) (*endpoint.Lease, error)

func (f provider) Acquire(ctx context.Context) (*endpoint.Lease, error) { return f(ctx) }

func TestEndpointErrors(t *testing.T) {
	for _, tt := range []struct {
		err  error
		code int
	}{
		{endpoint.ErrFull, 429},
		{endpoint.ErrClosed, 503},
		{context.DeadlineExceeded, 504},
		{nil, 502},
	} {
		releases := 0
		p := New(provider(func(ctx context.Context) (*endpoint.Lease, error) {
			if tt.err != nil {
				return nil, tt.err
			}
			return &endpoint.Lease{ID: "invalid", URL: "not HTTP", OnRelease: func() { releases++ }}, nil
		}), "worker", time.Second)
		rec := httptest.NewRecorder()
		p.ServeHTTP(rec, httptest.NewRequest("POST", "/query", nil))
		if rec.Code != tt.code || (tt.err == nil && releases != 1) {
			t.Errorf("err=%v code=%d releases=%d", tt.err, rec.Code, releases)
		}
	}
}

func TestUnsupportedRequestsDoNotWake(t *testing.T) {
	p := New(provider(func(context.Context) (*endpoint.Lease, error) {
		t.Fatal("unexpected wake")
		return nil, nil
	}), "worker", time.Second)
	for _, method := range []string{"CONNECT", "GET"} {
		r := httptest.NewRequest(method, "/", nil)
		if method == "GET" {
			r.Header.Set("Upgrade", "websocket")
		}
		rec := httptest.NewRecorder()
		p.ServeHTTP(rec, r)
		if rec.Code != 501 {
			t.Errorf("method=%s code=%d", method, rec.Code)
		}
	}
}

func TestAbortAfterSlotAssigned(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	releases := 0
	p := New(provider(func(context.Context) (*endpoint.Lease, error) {
		cancel()
		return &endpoint.Lease{ID: "w", URL: "http://127.0.0.1:0", OnRelease: func() { releases++ }}, nil
	}), "worker", time.Second)
	rec := httptest.NewRecorder()
	p.ServeHTTP(rec, httptest.NewRequestWithContext(ctx, "POST", "/query", nil))
	if releases != 1 || rec.Body.Len() != 0 {
		t.Fatal("failed to release canceled grant", rec.Body.String())
	}
}

func TestUnresponsiveWorkerReleasesLease(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		<-r.Context().Done()
	}))
	defer upstream.Close()
	releases := 0
	p := New(provider(func(context.Context) (*endpoint.Lease, error) {
		return &endpoint.Lease{ID: "w", URL: upstream.URL, OnRelease: func() { releases++ }}, nil
	}), "worker", 100*time.Millisecond)
	rec := httptest.NewRecorder()
	p.ServeHTTP(rec, httptest.NewRequest("GET", "/query", nil))
	if releases != 1 || rec.Code != http.StatusGatewayTimeout {
		t.Fatal(releases, rec.Code)
	}
}
