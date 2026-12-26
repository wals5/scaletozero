//go:build vmtest

package vmruntime

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/wals5/scaletozero/internal/protocol"
	"github.com/wals5/scaletozero/internal/scaling/pressure"
	"github.com/wals5/scaletozero/internal/testutil/vmnodes"
	"github.com/wals5/scaletozero/internal/vm/node"
)

// Pass through the first 16 MiB balloon step and interrupt the second one.
// The real guest must recover from a partially completed reduction.
type interruptedBalloon struct {
	node.Machine
	steps atomic.Int32
}

type balloonConn struct {
	net.Conn
	steps *atomic.Int32
}

func (m *interruptedBalloon) Dial(ctx context.Context, channel string) (net.Conn, error) {
	c, err := m.Machine.Dial(ctx, channel)
	if err == nil && channel == node.QMP {
		return &balloonConn{c, &m.steps}, nil
	}
	return c, err
}

func (c *balloonConn) Write(b []byte) (int, error) {
	var cmd struct {
		Execute string `json:"execute"`
	}
	if json.Unmarshal(b, &cmd) == nil && cmd.Execute == "balloon" && c.steps.Add(1) == 2 {
		return 0, errors.New("interrupted second balloon command")
	}
	return c.Conn.Write(b)
}

func TestActiveReclaimRollback(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 65*time.Second)
	defer cancel()
	pair := vmnodes.Pair(t)
	host := pair.Hosts["a"]
	var fault *interruptedBalloon
	pair.Hosts["a"] = launchFunc(func(ctx context.Context, spec node.Spec) (node.Machine, error) {
		m, err := host.Launch(ctx, spec)
		if err != nil {
			return nil, err
		}
		fault = &interruptedBalloon{Machine: m}
		return fault, nil
	})
	task := protocol.Task{ID: "rollback", Attempt: protocol.NewID(), Input: "inputs/large"}
	task.Output = protocol.OutputKey(task.ID, task.Attempt)
	store := newTransfer(t, task)
	qemu := os.Getenv("STZ_TEST_QEMU")
	if qemu == "" {
		qemu = "qemu-system-x86_64"
	}
	cfg := Config{Hosts: pair.Hosts, Initial: "a", QEMU: qemu, CPUs: 2, MemoryMiB: 512, Token: protocol.NewID(),
		Args: []string{"--listen=:9090", "--", "/object-worker"},
		Env: []string{"STZ_S3_ENDPOINT=" + strings.Replace(store.URL, "127.0.0.1", "10.0.2.2", 1), "STZ_S3_BUCKET=stz-tests",
			"AWS_ACCESS_KEY_ID=fixture", "AWS_SECRET_ACCESS_KEY=fixture-secret"},
		Pressure: &pressure.Policy{Min: pressure.Size{CPUs: 2, MemoryMiB: 480}, Interval: 400 * time.Millisecond, DownAfter: 2400 * time.Millisecond, Cooldown: 1600 * time.Millisecond}}
	r, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	w, err := r.Create(ctx, "balloon-test")
	if err != nil {
		t.Fatal(err)
	}
	if err := poll(ctx, func() (bool, error) {
		s, _ := r.worker.Status(ctx, w)
		return s.Phase == protocol.Ready, nil
	}); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() {
		res, err := r.worker.Work(ctx, w, task)
		if err == nil && (res.Output != task.Output || res.Bytes != int64(len(store.expected))) {
			err = fmt.Errorf("unexpected output: %+v", res)
		}
		done <- err
	}()
	select {
	case <-store.started:
	case err := <-done:
		t.Fatal("work ended before transfer", err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	for _, want := range []struct {
		memory  int64
		changes uint64
		steps   int32
	}{{512, 0, 3}, {480, 1, 5}} {
		err := poll(ctx, func() (bool, error) {
			p := r.Inventory()[0].Pressure
			if p.Failures > 1 || p.Changes > want.changes || p.OOMKills != 0 {
				return false, fmt.Errorf("unexpected pressure: %+v", p)
			}
			return p.State == "watching" && p.Failures == 1 && p.Changes == want.changes && p.MemoryMiB == want.memory, nil
		})
		if err != nil || fault.steps.Load() != want.steps {
			t.Fatalf("want %+v, steps %d, stats %+v, error %v", want, fault.steps.Load(), r.Inventory()[0].Pressure, err)
		}
		status, err := r.worker.Status(ctx, w)
		if err != nil || status.AdmissionBlocked || status.Active == nil || *status.Active != 1 || status.Admissions != 1 {
			t.Fatal(status, err)
		}
		t.Logf("verified %d MiB after %d balloon commands with the same active request", want.memory, want.steps)
	}
	store.unblock()
	if err := <-done; err != nil || !store.valid.Load() || store.gets.Load() != 1 || store.puts.Load() != 1 {
		t.Fatal("transfer lost or replayed", err)
	}
}
