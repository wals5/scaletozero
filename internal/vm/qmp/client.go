// Package qmp implements the subset of QEMU's machine protocol used by the VM runtime.
package qmp

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"time"
)

// Each command uses its own connection and has at most one outstanding
// request. A timeout therefore never leaves a reply for the next command.
type Client struct {
	dial func(context.Context) (net.Conn, error)
}

func New(dial func(context.Context) (net.Conn, error)) *Client { return &Client{dial: dial} }

type result struct {
	Status     string `json:"status"`
	Actual     *int64 `json:"actual"`
	ErrorDesc  string `json:"error-desc"`
	DowntimeMS *int64 `json:"downtime"`
}

type message struct {
	Greeting *struct{}                     `json:"QMP"`
	Event    string                        `json:"event"`
	Return   *result                       `json:"return"`
	Error    *struct{ Class, Desc string } `json:"error"`
}

func read(dec *json.Decoder) (message, error) {
	for {
		var m message
		if err := dec.Decode(&m); err != nil {
			return m, err
		}
		if m.Error != nil {
			return m, fmt.Errorf("%s: %s", m.Error.Class, m.Error.Desc)
		}
		if m.Event == "" {
			return m, nil
		}
	}
}

type request struct {
	Execute   string         `json:"execute"`
	Arguments map[string]any `json:"arguments,omitempty"`
}

func (c *Client) call(ctx context.Context, op string, args map[string]any) (r result, err error) {
	if err := ctx.Err(); err != nil {
		return r, err
	}
	if _, ok := ctx.Deadline(); !ok {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, 10*time.Second)
		defer cancel()
	}
	deadline, _ := ctx.Deadline()
	defer func() {
		if err != nil {
			if ctx.Err() != nil {
				err = ctx.Err()
			} else if !time.Now().Before(deadline) {
				err = context.DeadlineExceeded
			}
			err = fmt.Errorf("qmp %s: %w", op, err)
		}
	}()
	conn, err := c.dial(ctx)
	if err != nil {
		return r, err
	}
	// Some tunnel transports do not implement deadlines. Closing this one
	// connection interrupts both reads and writes on cancellation.
	stop := context.AfterFunc(ctx, func() { conn.Close() })
	defer func() {
		if stop() {
			conn.Close()
		}
	}()
	_ = conn.SetDeadline(deadline)
	dec, enc := json.NewDecoder(conn), json.NewEncoder(conn)
	m, err := read(dec)
	if err != nil {
		return r, err
	}
	if m.Greeting == nil {
		return r, errors.New("missing QMP greeting")
	}
	for _, cmd := range []request{{Execute: "qmp_capabilities"}, {Execute: op, Arguments: args}} {
		if err := enc.Encode(cmd); err != nil {
			return r, err
		}
		m, err = read(dec)
		// QEMU can shut down the monitor before it sends the quit reply.
		if cmd.Execute == "quit" && err == io.EOF && ctx.Err() == nil {
			return r, nil
		}
		if err != nil {
			return r, fmt.Errorf("%s reply: %w", cmd.Execute, err)
		}
		if m.Return == nil {
			return r, fmt.Errorf("missing %s response", cmd.Execute)
		}
	}
	return *m.Return, nil
}

func (c *Client) Status(ctx context.Context) (string, error) {
	r, err := c.call(ctx, "query-status", nil)
	if err == nil && r.Status == "" {
		err = errors.New("query-status: missing run state")
	}
	return r.Status, err
}

func (c *Client) Cont(ctx context.Context) error { _, err := c.call(ctx, "cont", nil); return err }
func (c *Client) Stop(ctx context.Context) error { _, err := c.call(ctx, "stop", nil); return err }
func (c *Client) Quit(ctx context.Context) error { _, err := c.call(ctx, "quit", nil); return err }

// Balloon asks the guest to converge on bytes of usable memory.
func (c *Client) Balloon(ctx context.Context, bytes int64) error {
	if bytes <= 0 {
		return errors.New("balloon target must be positive")
	}
	_, err := c.call(ctx, "balloon", map[string]any{"value": bytes})
	return err
}

func (c *Client) Memory(ctx context.Context) (int64, error) {
	r, err := c.call(ctx, "query-balloon", nil)
	if err != nil {
		return 0, err
	}
	if r.Actual == nil || *r.Actual < 0 {
		return 0, errors.New("query-balloon: invalid actual memory")
	}
	return *r.Actual, nil
}

func (c *Client) Incoming(ctx context.Context, uri string) error {
	_, err := c.call(ctx, "migrate-incoming", map[string]any{"uri": uri})
	return err
}

// SetDowntime sets QEMU's estimate for the final stop-and-copy phase.
func (c *Client) SetDowntime(ctx context.Context, target time.Duration) error {
	if target < time.Millisecond {
		return errors.New("migration downtime must be at least one millisecond")
	}
	_, err := c.call(ctx, "migrate-set-parameters", map[string]any{"downtime-limit": target.Milliseconds()})
	return err
}

func (c *Client) Migrate(ctx context.Context, uri string) error {
	_, err := c.call(ctx, "migrate", map[string]any{"uri": uri})
	return err
}

func (c *Client) Migration(ctx context.Context) (string, error) {
	status, _, err := c.MigrationWithDowntime(ctx)
	return status, err
}

// MigrationWithDowntime uses the same query as Migration. The optional
// downtime is in milliseconds, so even a reported zero is meaningful.
func (c *Client) MigrationWithDowntime(ctx context.Context) (string, *int64, error) {
	r, err := c.call(ctx, "query-migrate", nil)
	if err != nil {
		return "", nil, err
	}
	if r.ErrorDesc != "" {
		return r.Status, nil, fmt.Errorf("migration: %s", r.ErrorDesc)
	}
	if r.Status == "failed" {
		return r.Status, nil, errors.New("migration failed")
	}
	if r.Status == "" {
		return "none", nil, nil
	}
	return r.Status, r.DowntimeMS, nil
}

func (c *Client) Cancel(ctx context.Context) error {
	_, err := c.call(ctx, "migrate_cancel", nil)
	return err
}
