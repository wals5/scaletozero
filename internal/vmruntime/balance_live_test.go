//go:build vmtest

package vmruntime

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/wals5/scaletozero/internal/protocol"
	"github.com/wals5/scaletozero/internal/testutil/vmnodes"
	"github.com/wals5/scaletozero/internal/vm/node"
)

// Start a second controller's incoming VM while the first controller has
// a live object upload. The daemon must count both, refuse a third VM and
// automatically make room by moving the active worker without any replay.
func TestAutomaticCapacityMigration(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
	defer cancel()
	nodes := vmnodes.PairWithCapacity(t, 4, 1024)
	task := protocol.Task{ID: "balance", Attempt: protocol.NewID(), Input: "inputs/large"}
	task.Output = protocol.OutputKey(task.ID, task.Attempt)
	store := newTransfer(t, task)
	qemu := os.Getenv("STZ_TEST_QEMU")
	if qemu == "" {
		qemu = "qemu-system-x86_64"
	}
	cfg := Config{Hosts: nodes.Hosts, Initial: "a", Fallbacks: []string{"b"}, Placement: "balance",
		QEMU: qemu, CPUs: 2, MemoryMiB: 512, Token: protocol.NewID(),
		Args: []string{"--listen=:9090", "--", "/object-worker"},
		Env: []string{"STZ_S3_ENDPOINT=" + strings.Replace(store.URL, "127.0.0.1", "10.0.2.2", 1), "STZ_S3_BUCKET=stz-tests",
			"AWS_ACCESS_KEY_ID=fixture", "AWS_SECRET_ACCESS_KEY=fixture-secret"}}
	if err := cfg.CheckPlacement(ctx); err != nil {
		t.Fatal(err)
	}
	r, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	w, err := r.Create(ctx, "managed")
	if err != nil {
		t.Fatal(err)
	}
	assertBudget := func(name string, used int) {
		t.Helper()
		c, err := nodes.Hosts[name].(node.Reporter).Capacity(ctx)
		if err != nil || c.ReservedCPUs != 2*used || c.ReservedMiB != int64(512*used) {
			t.Fatal(name, used, c, err)
		}
	}
	assertBudget("a", 1)
	assertBudget("b", 0)
	if err := poll(ctx, func() (bool, error) {
		return r.Inventory()[0].Operation == "", nil
	}); err != nil {
		t.Fatal(err)
	}
	conn, err := net.DialTimeout("tcp", strings.TrimPrefix(w.URL, "http://"), 3*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	probe := sessionProbe{conn, bufio.NewReader(conn), w.ID, cfg.Token}
	if err := probe.check(); err != nil {
		t.Fatal(err)
	}
	// A manual change must update automatic placement even without
	// a pressure sampler.
	if _, err := r.Resize(ctx, w.ID, w.UID, Size{2, 480}); err != nil {
		t.Fatal(err)
	}
	if !r.vms[w.ID].manualLowRAM {
		t.Fatal("manual reduction was not recorded")
	}
	release, ok := r.BeginDispatch(w)
	if !ok {
		t.Fatal("expected dispatch")
	}
	defer release()
	if err := r.CancelPending(ctx, w); !errors.Is(err, ErrConflict) {
		t.Fatal("withdrew a dispatched worker", err)
	}
	result := make(chan error, 1)
	go func() {
		res, err := r.worker.Work(ctx, w, task)
		if err == nil && res.Output != task.Output {
			err = fmt.Errorf("unexpected output %v", res)
		}
		result <- err
	}()
	select {
	case <-store.started:
	case err := <-result:
		t.Fatal("task exited early", err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}

	plan := move{id: w.ID, uid: w.UID, from: "a", to: "b"}
	if err := r.migrate(ctx, plan); !errors.Is(err, ErrConflict) {
		t.Fatal("moved a busy guest with reduced RAM", err)
	}
	assertBudget("b", 0)
	if _, err := r.Resize(ctx, w.ID, w.UID, Size{2, 512}); err != nil {
		t.Fatal(err)
	}

	if r.vms[w.ID].manualLowRAM {
		t.Fatal("verified full RAM did not restore migration eligibility")
	}

	other := node.Spec{ID: "other", UID: protocol.NewID(), MAC: "02:01:02:03:04:05", CPUs: 2, MemoryMiB: 512, Incoming: true}
	side, err := nodes.Hosts["a"].Launch(ctx, other)
	if err != nil {
		t.Fatal(err)
	}
	defer side.Close()
	assertBudget("a", 2)
	if _, err := nodes.Hosts["a"].Launch(ctx, other); !errors.Is(err, node.ErrCapacity) {
		t.Fatal("quota admission", err)
	}
	if err := poll(ctx, func() (bool, error) {
		info := r.Inventory()[0]
		if info.UID != w.UID || info.Exited {
			return false, errors.New("worker lost")
		}
		return info.Host == "b" && info.Operation == "", nil
	}); err != nil {
		t.Fatal(err)
	}
	assertBudget("a", 1)
	assertBudget("b", 1)
	if err := probe.check(); err != nil {
		t.Fatal("lost original socket", err)
	}
	store.unblock()
	if err := <-result; err != nil || !store.valid.Load() || store.gets.Load() != 1 || store.puts.Load() != 1 {
		t.Fatal("lost or replayed transfer", err)
	}
	if err := side.Close(); err != nil {
		t.Fatal(err)
	}
	if err := r.Close(); err != nil {
		t.Fatal(err)
	}
	assertBudget("a", 0)
	assertBudget("b", 0)
}

// Simulate a controller that never got a usable supervisor response.
// A rejected stale UID must leave the new worker and its listeners intact.
func TestWithdrawBeforeFirstDispatch(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 35*time.Second)
	defer cancel()
	pair := vmnodes.PairWithCapacity(t, 2, 512)
	qemu := os.Getenv("STZ_TEST_QEMU")
	if qemu == "" {
		qemu = "qemu-system-x86_64"
	}
	r, err := New(Config{Hosts: pair.Hosts, Initial: "a", QEMU: qemu, CPUs: 2, MemoryMiB: 512,
		Token: protocol.NewID(), Args: []string{"--listen=:9090", "--", "/object-worker", "--root=/tmp"}})
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	w, err := r.Create(ctx, "pending")
	if err != nil {
		t.Fatal(err)
	}
	if err := poll(ctx, func() (bool, error) {
		return r.Inventory()[0].Operation == "", nil
	}); err != nil {
		t.Fatal(err)
	}
	stale := w
	stale.UID = protocol.NewID()
	if err := r.CancelPending(ctx, stale); !errors.Is(err, ErrConflict) {
		t.Fatal("stale cancellation", err)
	}
	if err := r.CancelPending(ctx, w); err != nil {
		t.Fatal(err)
	}
	if !r.Inventory()[0].Exited {
		t.Fatal("still live after withdrawal")
	}
	if err := r.Delete(ctx, w); err != nil {
		t.Fatal(err)
	}
	checkPortClosed(t, strings.TrimPrefix(w.URL, "http://"))
	c, err := pair.Hosts["a"].(node.Reporter).Capacity(ctx)
	if err != nil || c.ReservedCPUs != 0 || c.ReservedMiB != 0 || len(r.Inventory()) != 0 {
		t.Fatal("withdrew without releasing resources", c, err)
	}
}
