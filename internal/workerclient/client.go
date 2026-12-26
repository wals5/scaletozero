// Package workerclient speaks the authenticated compute_ctl protocol.
// Only the controller talks to these endpoints. No object data is proxied.
package workerclient

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"time"

	"github.com/wals5/scaletozero/internal/protocol"
	"github.com/wals5/scaletozero/internal/runtime"
)

type Client struct {
	http        *http.Client
	token       string
	workTimeout time.Duration
}

func New(token string, workTimeout time.Duration) *Client {
	return &Client{token: token, workTimeout: workTimeout, http: &http.Client{
		Transport:     &http.Transport{DisableCompression: true, IdleConnTimeout: 30 * time.Second, MaxResponseHeaderBytes: protocol.MaxBody},
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}}
}

func (c *Client) call(ctx context.Context, w runtime.Instance, method, path string, task *protocol.Task, expected int, out any) error {
	timeout := 5 * time.Second
	var body []byte
	if task != nil {
		timeout = c.workTimeout
		body, _ = json.Marshal(task)
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, method, w.URL+path, bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set(protocol.WorkerIDHeader, w.ID)
	req.Header.Set("Authorization", "Bearer "+c.token)
	if task != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	code := resp.StatusCode
	if code != expected {
		var detail string
		if task != nil {
			raw, _ := io.ReadAll(io.LimitReader(resp.Body, 256))
			if reason := protocol.FailureDetail(raw); reason != "" {
				detail = ": " + reason
			}
		}
		if task != nil && code >= 400 && code < 500 && code != 408 && code != 409 && code != 429 {
			return fmt.Errorf("%w (HTTP %d)%s", protocol.ErrRejected, code, detail)
		}
		return fmt.Errorf("worker %s returned HTTP %d%s", path, code, detail)
	}
	if out == nil {
		return nil
	}
	b, err := io.ReadAll(io.LimitReader(resp.Body, protocol.MaxBody+1))
	if err != nil || len(b) > protocol.MaxBody || json.Unmarshal(b, out) != nil {
		return errors.New("invalid worker response")
	}
	return nil
}

func (c *Client) Status(ctx context.Context, w runtime.Instance) (protocol.Status, error) {
	var s protocol.Status
	if err := c.call(ctx, w, "GET", "/status", nil, 200, &s); err != nil {
		return protocol.Status{}, err
	}
	if s.ID != w.ID || s.Slots < 1 || (s.Active != nil && (*s.Active < 0 || *s.Active > s.Slots)) {
		return protocol.Status{}, errors.New("worker identity or activity mismatch")
	}
	switch s.Phase {
	case protocol.Starting, protocol.Ready, protocol.Draining, protocol.Terminating, protocol.Failed:
		return s, nil
	}
	return protocol.Status{}, errors.New("invalid worker phase")
}

func (c *Client) Work(ctx context.Context, w runtime.Instance, t protocol.Task) (protocol.Result, error) {
	var result protocol.Result
	if err := c.call(ctx, w, "POST", "/work", &t, 200, &result); err != nil {
		return protocol.Result{}, err
	}
	if result.Output != t.Output || result.Bytes < 0 {
		return protocol.Result{}, errors.New("invalid result pointer")
	}
	return result, nil
}

func (c *Client) Drain(ctx context.Context, w runtime.Instance) error {
	return c.call(ctx, w, "POST", "/drain", nil, 204, nil)
}

func (c *Client) Terminate(ctx context.Context, w runtime.Instance) error {
	return c.call(ctx, w, "POST", "/terminate", nil, 202, nil)
}

// Reserve prevents drain during a machine operation. Reclaim additionally
// requires the supervisor to fence admissions while no requests are active.
func (c *Client) Reserve(ctx context.Context, w runtime.Instance, reclaim bool) (func() error, error) {
	op := "reserve"
	if reclaim {
		op = "idle"
	}
	return c.reserve(ctx, w, op)
}

// ReserveActive fences admissions and drain while resizing a busy worker.
// Requests already accepted by the worker can complete during the hold.
func (c *Client) ReserveActive(ctx context.Context, w runtime.Instance) (func() error, error) {
	return c.reserve(ctx, w, "adjust")
}

func (c *Client) reserve(ctx context.Context, w runtime.Instance, op string) (func() error, error) {
	id := protocol.NewID()
	if err := c.call(ctx, w, "POST", "/maintenance/"+op+"/"+id, nil, 204, nil); err != nil {
		return nil, err
	}
	return func() error {
		// Retry the same reservation once if the release was lost in transit.
		// The status gate also blocks claims until release or lease expiry.
		path := "/maintenance/release/" + id
		if err := c.call(context.Background(), w, "POST", path, nil, 204, nil); err != nil {
			return c.call(context.Background(), w, "POST", path, nil, 204, nil)
		}
		return nil
	}, nil
}

// ConfirmIdle is an explicit operator action, never an automatic recovery.
func (c *Client) ConfirmIdle(ctx context.Context, w runtime.Instance) error {
	return c.call(ctx, w, "POST", "/confirm-idle", nil, http.StatusNoContent, nil)
}
