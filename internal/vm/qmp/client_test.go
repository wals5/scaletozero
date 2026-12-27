package qmp

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"strings"
	"testing"
	"time"
)

const greeting = `{"QMP":{"version":{"qemu":{"micro":1,"minor":0,"major":10},"package":""},"capabilities":["oob"]}}`
const event = `{"event":"STOP","timestamp":{"seconds":1720000000,"microseconds":42}}`
const ok = `{"return":{}}`

// A real JSON stream per transaction. Events can arrive at negotiation time
// and between a command and its reply.
func monitor(t *testing.T, op, args, reply string) *Client {
	t.Helper()
	return New(func(ctx context.Context) (net.Conn, error) {
		c, s := net.Pipe()
		go func() {
			defer s.Close()
			dec := json.NewDecoder(s)
			fmt.Fprintln(s, greeting)
			for _, cmd := range []string{"qmp_capabilities", op} {
				var req struct {
					Execute   string
					Arguments json.RawMessage
				}
				if err := dec.Decode(&req); err != nil {
					t.Error(err)
					return
				}
				wantArgs, response := "", ok
				if cmd == op {
					wantArgs, response = args, reply
				}
				if req.Execute != cmd || string(req.Arguments) != wantArgs {
					t.Errorf("got %s %s, want %s %s", req.Execute, req.Arguments, cmd, wantArgs)
				}
				fmt.Fprintln(s, event)
				if response != "" {
					fmt.Fprintln(s, response)
				}
			}
		}()
		return c, nil
	})
}

func TestCommands(t *testing.T) {
	ctx := t.Context()
	status := monitor(t, "query-status", "", `{"return":{"running":true,"status":"running"}}`)
	for range 2 {
		if got, err := status.Status(ctx); err != nil || got != "running" {
			t.Fatalf("status=%q: %v", got, err)
		}
	}
	if err := monitor(t, "cont", "", ok).Cont(ctx); err != nil {
		t.Fatal(err)
	}
	if err := monitor(t, "stop", "", ok).Stop(ctx); err != nil {
		t.Fatal(err)
	}
	if err := monitor(t, "quit", "", "").Quit(ctx); err != nil {
		t.Fatal(err)
	}
	if err := monitor(t, "balloon", `{"value":8589934592}`, ok).Balloon(ctx, 8<<30); err != nil {
		t.Fatal(err)
	}
	if n, err := monitor(t, "query-balloon", "", `{"return":{"actual":8589934592}}`).Memory(ctx); err != nil || n != 8<<30 {
		t.Fatalf("memory %d: %v", n, err)
	}
	if err := monitor(t, "migrate-set-parameters", `{"downtime-limit":50}`, ok).SetDowntime(ctx, 50*time.Millisecond); err != nil {
		t.Fatal(err)
	}
	if err := status.SetDowntime(ctx, time.Microsecond); err == nil {
		t.Fatal("zero downtime budget after rounding")
	}
	const uri = "unix:/vm/socket"
	const arg = `{"uri":"unix:/vm/socket"}`
	if err := monitor(t, "migrate-incoming", arg, ok).Incoming(ctx, uri); err != nil {
		t.Fatal(err)
	}
	if err := monitor(t, "migrate", arg, ok).Migrate(ctx, uri); err != nil {
		t.Fatal(err)
	}
	if err := monitor(t, "migrate_cancel", "", ok).Cancel(ctx); err != nil {
		t.Fatal(err)
	}
}

func TestMigration(t *testing.T) {
	for _, tc := range []struct{ reply, want, msg string }{
		{ok, "none", ""},
		{`{"return":{"status":"active","ram":{"transferred":131072}}}`, "active", ""},
		{`{"return":{"status":"failed","error-desc":"destination offline"}}`, "failed", "destination offline"},
		{`{"return":{"status":"completed"}}`, "completed", ""},
		{`{"error":{"class":"GenericError","desc":"backup in progress"}}`, "", "backup in progress"},
		{`{}`, "", "missing"},
		{"", "", "EOF"},
	} {
		got, err := monitor(t, "query-migrate", "", tc.reply).Migration(t.Context())
		if got != tc.want || (err != nil) != (tc.msg != "") || (err != nil && !strings.Contains(err.Error(), tc.msg)) {
			t.Errorf("reply %s gave %q and %v", tc.reply, got, err)
		}
	}
}

func TestReportedDowntime(t *testing.T) {
	for _, tc := range []struct {
		reply string
		want  int64 // -1 means QEMU omitted the field
	}{
		{`{"return":{"status":"completed","downtime":39,"total-time":3861}}`, 39},
		{`{"return":{"status":"completed","downtime":0}}`, 0},
		{`{"return":{"status":"completed","expected-downtime":300}}`, -1},
	} {
		state, ms, err := monitor(t, "query-migrate", "", tc.reply).MigrationWithDowntime(t.Context())
		if err != nil || state != "completed" || (ms == nil) != (tc.want == -1) || ms != nil && *ms != tc.want {
			t.Fatalf("response %s: state=%q, downtime=%v, err=%v", tc.reply, state, ms, err)
		}
	}
}

type noDeadline struct{ net.Conn }

func (noDeadline) SetDeadline(time.Time) error { return errors.ErrUnsupported }

func TestCancellationClosesStream(t *testing.T) {
	for _, timeout := range []bool{false, true} {
		ctx, cancel := context.WithCancel(t.Context())
		if timeout {
			cancel()
			ctx, cancel = context.WithTimeout(t.Context(), 50*time.Millisecond)
		}
		closed := make(chan error, 1)
		client := New(func(ctx context.Context) (net.Conn, error) {
			c, s := net.Pipe()
			go func() {
				defer s.Close()
				fmt.Fprintln(s, greeting)
				if !timeout {
					cancel()
				}
				_, err := io.Copy(io.Discard, s)
				closed <- err
			}()
			return noDeadline{c}, nil
		})
		_, err := client.Status(ctx)
		if !errors.Is(err, ctx.Err()) {
			t.Fatalf("status: %v, context: %v", err, ctx.Err())
		}
		cancel()
		select {
		case <-closed:
		case <-time.After(time.Second):
			t.Fatal("leaked connection")
		}
	}
}
