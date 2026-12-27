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

// By default each command owns its connection. A move can use a short-lived
// session to avoid negotiating a new tunnel for each cutover command.
type Client struct {
	dial    func(context.Context) (net.Conn, error)
	session *session
}

type session struct {
	conn  net.Conn
	dec   *json.Decoder
	enc   *json.Encoder
	major int
}

func (s *session) close() {
	if s.conn != nil {
		s.conn.Close()
		*s = session{}
	}
}

// Session returns a private, sequential client and its release function.
// A failed command discards the stream. Commands are never replayed.
func (c *Client) Session() (*Client, func()) {
	s := new(session)
	return &Client{dial: c.dial, session: s}, s.close
}

func New(dial func(context.Context) (net.Conn, error)) *Client { return &Client{dial: dial} }

type result struct {
	QEMUMajor int   `json:"-"` // from this connection's greeting
	Enabled   *bool `json:"enabled"`
	MigrationInfo
	Actual    *int64 `json:"actual"`
	ErrorDesc string `json:"error-desc"`
}

// MigrationInfo retains QEMU's own counters separately from controller timings.
type MigrationInfo struct {
	Status string `json:"status"`
	RAM    struct {
		DirtySyncs int64 `json:"dirty-sync-count"`
	} `json:"ram"`
	DowntimeMS *int64 `json:"downtime"`
}

type message struct {
	Greeting *struct {
		Version struct {
			QEMU struct {
				Major int `json:"major"`
			} `json:"qemu"`
		} `json:"version"`
	} `json:"QMP"`
	Event  string                        `json:"event"`
	Return *result                       `json:"return"`
	Error  *struct{ Class, Desc string } `json:"error"`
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
	s := c.session
	if s == nil {
		s = new(session)
		defer s.close()
	}
	fresh := s.conn == nil
	if fresh {
		conn, err := c.dial(ctx)
		if err != nil {
			return r, err
		}
		s.conn, s.dec, s.enc = conn, json.NewDecoder(conn), json.NewEncoder(conn)
	}
	// Some tunnels do not implement deadlines. Capture this connection so
	// a late cancellation cannot close a subsequent recovery connection.
	conn := s.conn
	stop := context.AfterFunc(ctx, func() { conn.Close() })
	defer func() {
		if !stop() || err != nil {
			s.close()
		}
	}()
	_ = conn.SetDeadline(deadline)
	commands := []request{{Execute: op, Arguments: args}}
	if fresh {
		m, err := read(s.dec)
		if err != nil {
			return r, err
		}
		if m.Greeting == nil {
			return r, errors.New("missing QMP greeting")
		}
		s.major = m.Greeting.Version.QEMU.Major
		commands = append([]request{{Execute: "qmp_capabilities"}}, commands...)
	}
	for _, cmd := range commands {
		if err := s.enc.Encode(cmd); err != nil {
			return r, err
		}
		m, err := read(s.dec)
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
		r = *m.Return
	}
	r.QEMUMajor = s.major
	return r, nil
}

var ErrLiveMigrationUnsupported = errors.New("TCG live migration requires QEMU 9.0 or later")

// CheckLiveMigration checks the source before live pre-copy. Older TCG can
// miss writes between dirty bitmap syncs (QEMU 03bfc2188f06). Frozen template
// capture has no running vCPUs and does not need this check.
func (c *Client) CheckLiveMigration(ctx context.Context) error {
	r, err := c.call(ctx, "query-kvm", nil)
	if err != nil {
		return err
	}
	switch {
	case r.Enabled == nil:
		return errors.New("query-kvm: missing enabled flag")
	case *r.Enabled:
		return nil
	case r.QEMUMajor <= 0:
		return errors.New("QMP greeting missing QEMU major version")
	case r.QEMUMajor < 9:
		return fmt.Errorf("%w (source major version %d)", ErrLiveMigrationUnsupported, r.QEMUMajor)
	default:
		return nil
	}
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
	info, err := c.QueryMigration(ctx)
	return info.Status, err
}

func (c *Client) QueryMigration(ctx context.Context) (MigrationInfo, error) {
	r, err := c.call(ctx, "query-migrate", nil)
	if err != nil {
		return MigrationInfo{}, err
	}
	if r.ErrorDesc != "" {
		return r.MigrationInfo, fmt.Errorf("migration: %s", r.ErrorDesc)
	}
	if r.Status == "failed" {
		return r.MigrationInfo, errors.New("migration failed")
	}
	if r.Status == "" {
		r.Status = "none"
	}
	return r.MigrationInfo, nil
}

func (c *Client) Cancel(ctx context.Context) error {
	_, err := c.call(ctx, "migrate_cancel", nil)
	return err
}
