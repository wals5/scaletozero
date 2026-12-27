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
	return monitorWithGreeting(t, greeting, op, args, reply)
}

func monitorWithGreeting(t *testing.T, hello, op, args, reply string) *Client {
	t.Helper()
	return New(func(ctx context.Context) (net.Conn, error) {
		c, s := net.Pipe()
		go func() {
			defer s.Close()
			dec := json.NewDecoder(s)
			fmt.Fprintln(s, hello)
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

func TestCheckLiveMigration(t *testing.T) {
	const old = `{"QMP":{"version":{"qemu":{"major":8,"minor":1,"micro":5}}}}`
	const fixed = `{"QMP":{"version":{"qemu":{"major":9,"minor":0,"micro":0}}}}`
	const tcg = `{"return":{"enabled":false,"present":true}}`
	for _, tc := range []struct{ name, hello, reply, want string }{
		{"old TCG with KVM available", old, tcg, ErrLiveMigrationUnsupported.Error()},
		{"old KVM", old, `{"return":{"enabled":true,"present":true}}`, ""},
		{"first fixed TCG", fixed, tcg, ""},
		{"new TCG", greeting, `{"return":{"enabled":false,"present":false}}`, ""},
		{"unknown accelerator", greeting, `{"return":{"present":true}}`, "missing enabled flag"},
		{"unknown TCG version", `{"QMP":{}}`, tcg, "missing QEMU major version"},
		{"query failed", greeting, `{"error":{"class":"GenericError","desc":"unavailable"}}`, "unavailable"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m := monitorWithGreeting(t, tc.hello, "query-kvm", "", tc.reply)
			calls := 0
			c := New(func(ctx context.Context) (net.Conn, error) {
				calls++
				return m.dial(ctx)
			})
			err := c.CheckLiveMigration(t.Context())
			if calls != 1 || (err == nil) != (tc.want == "") || err != nil && !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("connections=%d, error=%v, want %q", calls, err, tc.want)
			}
			if errors.Is(err, ErrLiveMigrationUnsupported) != (tc.want == ErrLiveMigrationUnsupported.Error()) {
				t.Fatalf("wrong compatibility error: %v", err)
			}
		})
	}
}

func TestFrozenMigrationOnOlderTCG(t *testing.T) {
	const uri = "unix:/vm/send"
	m := monitorWithGreeting(t, `{"QMP":{"version":{"qemu":{"major":8}}}}`, "migrate", `{"uri":"unix:/vm/send"}`, ok)
	if err := m.Migrate(t.Context(), uri); err != nil {
		t.Fatal(err)
	}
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
		info, err := monitor(t, "query-migrate", "", tc.reply).QueryMigration(t.Context())
		state, ms := info.Status, info.DowntimeMS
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

func TestSessionReusesNegotiationUntilCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	recovery := monitor(t, "query-status", "", `{"return":{"status":"running"}}`)
	calls := 0
	client, release := New(func(ctxDial context.Context) (net.Conn, error) {
		calls++
		if calls > 1 {
			return recovery.dial(ctxDial)
		}
		c, s := net.Pipe()
		go func() {
			defer s.Close()
			dec := json.NewDecoder(s)
			fmt.Fprintln(s, greeting)
			for _, cmd := range []string{"qmp_capabilities", "query-migrate", "query-status"} {
				var got request
				if err := dec.Decode(&got); err != nil || got.Execute != cmd {
					t.Errorf("want %q, got %q: %v", cmd, got.Execute, err)
					return
				}
				fmt.Fprintln(s, event)
				switch cmd {
				case "qmp_capabilities":
					fmt.Fprintln(s, ok)
				case "query-migrate":
					fmt.Fprintln(s, `{"return":{"status":"completed","ram":{"dirty-sync-count":5},"downtime":0}}`)
				case "query-status":
					cancel()
					_, _ = io.Copy(io.Discard, s)
				}
			}
		}()
		return noDeadline{c}, nil
	}).Session()
	defer release()
	info, err := client.QueryMigration(ctx)
	if err != nil || info.Status != "completed" || info.RAM.DirtySyncs != 5 || info.DowntimeMS == nil || *info.DowntimeMS != 0 {
		t.Fatalf("query-migrate: %+v, %v", info, err)
	}
	if _, err := client.Status(ctx); !errors.Is(err, context.Canceled) || calls != 1 {
		t.Fatalf("cancelled session: %d dials, %v", calls, err)
	}
	if state, err := client.Status(t.Context()); err != nil || state != "running" || calls != 2 {
		t.Fatalf("fresh status: %q, %d dials, %v", state, calls, err)
	}
}
