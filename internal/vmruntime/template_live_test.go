//go:build vmtest

package vmruntime

import (
	"context"
	"errors"
	"net"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/wals5/scaletozero/internal/protocol"
	"github.com/wals5/scaletozero/internal/testutil/vmnodes"
	"github.com/wals5/scaletozero/internal/vm/node"
)

// Let QEMU enter incoming mode but block delivery of the first RAM pages.
type stalledRestore struct {
	node.Machine
	blocked chan net.Conn
}

func (m *stalledRestore) Dial(ctx context.Context, channel string) (net.Conn, error) {
	if channel != node.Receive {
		return m.Machine.Dial(ctx, channel)
	}
	a, b := net.Pipe()
	m.blocked <- b
	return a, nil
}

func TestSnapshotLinkLossAndColdFallback(t *testing.T) {
	pair := vmnodes.Pair(t)
	ctx, cancel := context.WithTimeout(t.Context(), 70*time.Second)
	defer cancel()
	host := pair.Hosts["a"]
	blocked := make(chan net.Conn, 1)
	outage := true
	pair.Hosts["a"] = launchFunc(func(ctx context.Context, s node.Spec) (node.Machine, error) {
		if s.Incoming && outage {
			outage = false
			return nil, context.DeadlineExceeded
		}
		m, err := host.Launch(ctx, s)
		if err == nil && s.Incoming {
			return &stalledRestore{m, blocked}, nil
		}
		return m, err
	})
	qemu := os.Getenv("STZ_TEST_QEMU")
	if qemu == "" {
		qemu = "qemu-system-x86_64"
	}
	task := protocol.Task{ID: "fallback", Attempt: protocol.NewID(), Input: "inputs/large"}
	task.Output = protocol.OutputKey(task.ID, task.Attempt)
	store := newTransfer(t, task)
	store.unblock()
	cfg := Config{SnapshotDir: t.TempDir(), Hosts: pair.Hosts, Initial: "a", QEMU: qemu, CPUs: 2, MemoryMiB: 512, Token: protocol.NewID(),
		Args: []string{"--listen=:9090", "--", "/object-worker"},
		Env: []string{"STZ_S3_ENDPOINT=" + strings.Replace(store.URL, "127.0.0.1", "10.0.2.2", 1), "STZ_S3_BUCKET=stz-tests",
			"AWS_ACCESS_KEY_ID=fixture", "AWS_SECRET_ACCESS_KEY=fixture-secret"}}
	r, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	seed, err := r.Create(ctx, "seed")
	if err != nil {
		t.Fatal(err)
	}
	if err := poll(ctx, func() (bool, error) {
		vm := r.Inventory()[0]
		return vm.Operation == "" && vm.Startup == buildTemplate && vm.SnapshotBytes > 0, nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := r.worker.Drain(ctx, seed); err != nil {
		t.Fatal(err)
	}
	if err := r.worker.Terminate(ctx, seed); err != nil {
		t.Fatal(err)
	}
	if err := poll(ctx, func() (bool, error) { return r.Inventory()[0].Exited, nil }); err != nil {
		t.Fatal(err)
	}
	if err := r.Delete(ctx, seed); err != nil {
		t.Fatal(err)
	}
	image := r.TemplateStatus()
	if _, err := r.Create(ctx, "stalled"); !errors.Is(err, context.DeadlineExceeded) || r.TemplateStatus() != image || image.State != "ready" || image.Bytes == 0 || len(r.Inventory()) != 0 {
		t.Fatal("transient placement failure invalidated a healthy snapshot", err, r.TemplateStatus())
	}
	broken, err := r.Create(ctx, "stalled")
	if err != nil {
		t.Fatal(err)
	}
	select {
	case peer := <-blocked:
		defer peer.Close()
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if _, ok := r.BeginDispatch(broken); ok {
		t.Fatal("unconfirmed image became available")
	}
	if _, err := r.Resize(ctx, broken.ID, broken.UID, Size{2, 512}); !errors.Is(err, ErrConflict) {
		t.Fatal("resize during restore", err)
	}
	r.vms[broken.ID].gw.Switch.Close()
	quick, stop := context.WithTimeout(ctx, 3*time.Second)
	defer stop()
	if err := poll(quick, func() (bool, error) { vm := r.Inventory()[0]; return vm.Exited && vm.Operation == "", nil }); err != nil {
		t.Fatal("restore pinned capacity", err)
	}
	if timing := r.Inventory()[0].Timing; timing.Restore.TotalUS != 0 || timing.PreparedUS != 0 || timing.FirstDispatchUS != 0 {
		t.Fatal("published an incomplete restore", timing)
	}
	if r.template.image != nil || !r.template.disabled {
		t.Fatal("disabled template still holds disk space")
	}
	if err := r.Delete(ctx, broken); err != nil {
		t.Fatal(err)
	}
	checkPortClosed(t, strings.TrimPrefix(broken.URL, "http://"))
	w, err := r.Create(ctx, "fresh")
	if err != nil {
		t.Fatal(err)
	}
	if err := poll(ctx, func() (bool, error) {
		vm := r.Inventory()[0]
		return vm.Operation == "" && vm.Startup == coldFallback, nil
	}); err != nil {
		t.Fatal(err)
	}
	if store.gets.Load() != 0 {
		t.Fatal("work escaped before admission")
	}
	got, err := r.worker.Work(ctx, w, task)
	if err != nil || got.Output != task.Output || !store.valid.Load() || store.gets.Load() != 1 || store.puts.Load() != 1 {
		t.Fatal(got, err)
	}
}

// A legacy host may reject boot options it does not understand. Subsequent
// provisioning must no longer send the unsupported template request.
func TestSnapshotPlacementRejection(t *testing.T) {
	qemu := os.Getenv("STZ_TEST_QEMU")
	if qemu == "" {
		qemu = "qemu-system-x86_64"
	}
	calls := 0
	refused := node.ErrInvalidSpec
	host := launchFunc(func(_ context.Context, s node.Spec) (node.Machine, error) {
		calls++
		if s.Guest.Template != (calls == 1) || s.Incoming || calls == 2 && s.Guest.ID != s.ID {
			t.Fatal("wrong retry specification", calls, s.ID)
		}
		return nil, refused
	})
	r, err := New(Config{SnapshotDir: t.TempDir(), Hosts: map[string]node.Host{"a": host}, Initial: "a", QEMU: qemu, CPUs: 2, MemoryMiB: 512, Token: protocol.NewID(), Args: []string{"--", "/engine"}})
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	for range 2 {
		if _, err := r.Create(t.Context(), "one"); !errors.Is(err, refused) {
			t.Fatal(err)
		}
	}
	if calls != 2 || len(r.Inventory()) != 0 || r.template.image != nil {
		t.Fatal("failed launch retained capacity or template", calls)
	}
}

// Cancellation or a host timeout before touching the image permits a retry.
func TestSnapshotPlacementDeadline(t *testing.T) {
	qemu := os.Getenv("STZ_TEST_QEMU")
	if qemu == "" {
		qemu = "qemu-system-x86_64"
	}
	caller, cancel := context.WithCancel(t.Context())
	defer cancel()
	calls := 0
	host := launchFunc(func(ctx context.Context, s node.Spec) (node.Machine, error) {
		calls++
		if !s.Guest.Template {
			t.Fatal("premature fallback", calls)
		}
		if calls == 1 {
			cancel()
			<-ctx.Done()
			return nil, ctx.Err()
		}
		return nil, context.DeadlineExceeded
	})
	r, err := New(Config{SnapshotDir: t.TempDir(), Hosts: map[string]node.Host{"a": host}, Initial: "a", QEMU: qemu, CPUs: 2, MemoryMiB: 512, Token: protocol.NewID(), Args: []string{"--", "/engine"}})
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	if _, err := r.Create(caller, "one"); !errors.Is(err, context.Canceled) || r.template.disabled || r.template.users != 0 || r.template.id != "" {
		t.Fatal("caller cancellation prevented retry", err)
	}
	if _, err := r.Create(t.Context(), "one"); !errors.Is(err, context.DeadlineExceeded) || r.template.disabled || r.template.image == nil || calls != 2 || r.template.id != "" || r.template.users != 0 {
		t.Fatal("template launch timeout prevented capture retry", err, calls)
	}
}
