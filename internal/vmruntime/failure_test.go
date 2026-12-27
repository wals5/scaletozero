//go:build vmtest

package vmruntime

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/wals5/scaletozero/internal/protocol"
	"github.com/wals5/scaletozero/internal/runtime"
	"github.com/wals5/scaletozero/internal/testutil/vmnodes"
	"github.com/wals5/scaletozero/internal/vm/network"
	"github.com/wals5/scaletozero/internal/vm/node"
)

// Pause a real migration at a protocol boundary. All streams, including
// pre-copy, go to the two real daemons. The test injects no transport errors.
type stagedHost struct {
	node.Host
	waiting   chan *stagedMachine
	afterCopy bool
}

type stagedMachine struct {
	node.Machine
	host      *stagedHost
	receiving bool
	proceed   chan struct{}
}

func (h *stagedHost) Launch(ctx context.Context, s node.Spec) (node.Machine, error) {
	m, err := h.Host.Launch(ctx, s)
	if err != nil {
		return nil, err
	}
	return &stagedMachine{Machine: m, host: h, proceed: make(chan struct{})}, nil
}

func (m *stagedMachine) hold(ctx context.Context) error {
	select {
	case m.host.waiting <- m:
	case <-ctx.Done():
		return ctx.Err()
	}
	select {
	case <-m.proceed:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (m *stagedMachine) Dial(ctx context.Context, channel string) (net.Conn, error) {
	if channel == node.Receive {
		m.receiving = true
		if !m.host.afterCopy {
			if err := m.hold(ctx); err != nil {
				return nil, err
			}
		}
	}
	c, err := m.Machine.Dial(ctx, channel)
	if err == nil && channel == node.QMP && m.host.afterCopy {
		return &stagedMonitor{c, m, ctx}, nil
	}
	return c, err
}

type stagedMonitor struct {
	net.Conn
	m   *stagedMachine
	ctx context.Context
}

func (c *stagedMonitor) Write(p []byte) (int, error) {
	// The first command on this session after Receive checks the target
	// just before NIC commit. The source already confirmed postmigrate.
	if c.m.receiving {
		c.m.receiving = false
		if err := c.m.hold(c.ctx); err != nil {
			return 0, err
		}
	}
	return c.Conn.Write(p)
}

// Drop one monitor connection after source stop and before its recovery.
type interruptedSource struct {
	node.Machine
	interrupt atomic.Bool
}

func (m *interruptedSource) Dial(ctx context.Context, channel string) (net.Conn, error) {
	if channel == node.QMP && m.interrupt.Swap(false) {
		return nil, syscall.ECONNRESET
	}
	return m.Machine.Dial(ctx, channel)
}

func TestVMNodeFailures(t *testing.T) {
	qemu := recordQEMUPIDs(t)
	pair := vmnodes.Pair(t)
	a, b := pair.Nodes["a"], pair.Nodes["b"]
	target := &stagedHost{Host: pair.Hosts["b"], waiting: make(chan *stagedMachine)}
	pair.Hosts["b"] = target
	gatewayDir := t.TempDir()
	t.Setenv("TMPDIR", gatewayDir)
	cfg := Config{Hosts: pair.Hosts, Initial: "a", QEMU: qemu, Token: protocol.NewID(), CPUs: 2, MemoryMiB: 256,
		Ports: []int{8080}, Args: []string{"--listen=:9090", "--", "/object-worker", "--root=/tmp"}}
	r, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 100*time.Second)
	defer cancel()
	w, err := r.Create(ctx, "node-failure")
	if err != nil {
		t.Fatal(err)
	}
	ready, stop := context.WithTimeout(ctx, 40*time.Second)
	defer stop()
	if err := waitForBoot(ready, r, w); err != nil {
		t.Fatal("guest readiness:", err)
	}

	source := r.vms[w.ID]
	onSource := &interruptedSource{Machine: source.running}
	source.running = onSource
	gatewayPID := checkProcess(t, os.Getpid(), gatewayDir, "ethernet")
	sourcePID := checkProcess(t, a.PID, a.Dir, "qmp", "net")
	addr := source.gw.Address(network.Control)
	conn, err := net.DialTimeout("tcp", addr, 3*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	probe := sessionProbe{conn, bufio.NewReader(conn), w.ID, cfg.Token}
	checkSource := func() {
		t.Helper()
		info := r.Inventory()
		if len(info) != 1 || info[0].UID != w.UID || info[0].Host != "a" || info[0].Exited || info[0].Operation != "" {
			t.Fatalf("source identity or lifecycle changed: %+v", info)
		}
		if err := probe.check(); err != nil {
			t.Fatal("original TCP session:", err)
		}
		if got, err := r.Resources(ctx, w.ID, w.UID); err != nil || got.Size != (Size{2, 256}) {
			t.Fatalf("source resources: %+v %v", got, err)
		}
	}
	checkSource()
	conflicts := func(uid string) {
		t.Helper()
		instance := w
		instance.UID = uid
		_, read := r.Resources(ctx, w.ID, uid)
		_, resize := r.Resize(ctx, w.ID, uid, Size{1, 256})
		move := r.Migrate(ctx, w.ID, uid, "b")
		for op, err := range map[string]error{"inspect": read, "resize": resize, "migrate": move, "delete": r.Delete(ctx, instance)} {
			if !errors.Is(err, ErrConflict) {
				t.Fatalf("%s should conflict, got %v", op, err)
			}
		}
	}
	stale := w
	stale.UID = protocol.NewID()
	conflicts(stale.UID)

	move := func(ctx context.Context) (*stagedMachine, <-chan error) {
		t.Helper()
		done := make(chan error, 1)
		go func() { done <- r.Migrate(ctx, w.ID, w.UID, "b") }()
		select {
		case m := <-target.waiting:
			return m, done
		case err := <-done:
			t.Fatalf("migration ended before fault: %v", err)
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
		return nil, nil
	}

	// The destination exists, but pre-copy hasn't started. Cancel the
	// request while the source is still running and holding a reservation.
	request, abort := context.WithTimeout(ctx, 25*time.Second)
	defer abort()
	_, done := move(request)
	destPID := checkProcess(t, b.PID, b.Dir, "qmp", "net", "receive")
	list, err := r.List(ctx)
	if err != nil || len(list) != 1 || !list[0].Maintenance || r.Inventory()[0].Operation != "migrate" {
		t.Fatalf("missing maintenance state: %+v %v", list, err)
	}
	conflicts(w.UID)
	if err := r.worker.Drain(ctx, w); err == nil || !strings.Contains(err.Error(), "HTTP 409") {
		t.Fatal("expected drain conflict during migration:", err)
	}
	abort()
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatal("cancel:", err)
	}
	checkReleased(t, b.Dir, destPID)
	checkSource()
	t.Log("cancel released destination and maintenance reservation, concurrent operations refused")

	// Stop b only after QEMU has actually stopped a. Recovery must run
	// cont on a and preserve both its identity and the existing TCP flow.
	target.afterCopy = true
	request, finish := context.WithTimeout(ctx, 35*time.Second)
	defer finish()
	paused, done := move(request)
	destPID = checkProcess(t, b.PID, b.Dir, "qmp", "net")
	if state, err := monitor(source.running).Status(request); err != nil || state != "postmigrate" {
		t.Fatal("expected stopped source before cutover:", state, err)
	}
	b.Stop()
	checkReleased(t, b.Dir, destPID)
	onSource.interrupt.Store(true)
	close(paused.proceed)
	if err := <-done; err == nil || !strings.Contains(err.Error(), "waiting for paused") {
		t.Fatal("target lost before cutover:", err)
	}
	if onSource.interrupt.Load() {
		t.Fatal("missing recovery probe")
	}
	checkSource()
	if err := r.Migrate(ctx, w.ID, w.UID, "b"); !errors.Is(err, syscall.ECONNREFUSED) {
		t.Fatal("offline destination accepted a new VM:", err)
	}
	checkSource()
	t.Log("target shutdown after pre-copy and launch refusal both recovered on the same source socket")

	// Loss of the active node is terminal. Retire the gateway even though
	// the lease connection can no longer confirm the remote shutdown.
	a.Stop()
	checkReleased(t, a.Dir, sourcePID)
	if err := poll(ctx, func() (bool, error) {
		list, err := r.List(ctx)
		return len(list) == 1 && list[0].Exited, err
	}); err != nil {
		t.Fatal("source loss:", err)
	}
	if err := r.Delete(ctx, stale); !errors.Is(err, ErrConflict) {
		t.Fatal("stale delete:", err)
	}
	deleteAfterDisconnect(t, ctx, r, w)
	if err := r.Delete(ctx, w); err != nil || len(r.Inventory()) != 0 {
		t.Fatal("retry delete:", err)
	}
	checkReleased(t, gatewayDir, gatewayPID)
	for _, address := range []string{addr, source.gw.Address(network.Resources), source.gw.Address(8080),
		strings.TrimPrefix(a.Endpoint, "https://"), strings.TrimPrefix(b.Endpoint, "https://")} {
		checkPortClosed(t, address)
	}
	if _, err := r.Create(ctx, w.ID); !errors.Is(err, syscall.ECONNREFUSED) || len(r.Inventory()) != 0 {
		t.Fatal("offline source launch:", err)
	}
	checkReleased(t, gatewayDir, qemuProcess{pid: readPID(t, gatewayDir)})
	t.Log("source loss retired UID, QEMU processes, forwarded ports and private sockets")
}

// Record only QEMUs launched by this test. exec preserves the PID, and
// each node (and the gateway) has its own private temporary directory.
func recordQEMUPIDs(t *testing.T) string {
	t.Helper()
	qemu := os.Getenv("STZ_TEST_QEMU")
	if qemu == "" {
		qemu = "qemu-system-x86_64"
	}
	path := filepath.Join(t.TempDir(), "qemu")
	script := `#!/bin/sh
set -eu
echo $$ > "$TMPDIR/test.pid"
exec "$STZ_REAL_QEMU" "$@"
`
	if err := os.WriteFile(path, []byte(script), 0700); err != nil {
		t.Fatal(err)
	}
	t.Setenv("STZ_REAL_QEMU", qemu)
	t.Setenv("STZ_TEST_QEMU", path)
	return path
}

func readPID(t *testing.T, dir string) string {
	t.Helper()
	path := filepath.Join(dir, "test.pid")
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	return strings.TrimSpace(string(b))
}

func deleteAfterDisconnect(t *testing.T, ctx context.Context, r *Runtime, w runtime.Instance) {
	t.Helper()
	if err := r.Delete(ctx, w); err != nil && !errors.Is(err, io.EOF) && !errors.Is(err, syscall.EPIPE) && !errors.Is(err, syscall.ECONNRESET) {
		t.Fatal("release after source loss:", err)
	}
}

func checkPortClosed(t *testing.T, address string) {
	t.Helper()
	c, err := net.DialTimeout("tcp4", address, time.Second)
	if err == nil {
		c.Close()
	}
	if !errors.Is(err, syscall.ECONNREFUSED) {
		t.Fatalf("%s still listening or could not verify closure: %v", address, err)
	}
}

type qemuProcess struct {
	pid, dir string
}

func (p qemuProcess) gone() bool {
	_, processErr := os.Stat("/proc/" + p.pid)
	_, dirErr := os.Stat(p.dir)
	return errors.Is(processErr, os.ErrNotExist) && (p.dir == "" || errors.Is(dirErr, os.ErrNotExist))
}

func checkProcess(t *testing.T, parent int, dir string, sockets ...string) qemuProcess {
	t.Helper()
	pid := readPID(t, dir)
	status, err := os.ReadFile("/proc/" + pid + "/status")
	if err != nil || !bytes.Contains(status, []byte(fmt.Sprintf("PPid:\t%d\n", parent))) {
		t.Fatalf("expected process %s to be a child of %d: %v", pid, parent, err)
	}
	argv, err := os.ReadFile("/proc/" + pid + "/cmdline")
	if err != nil {
		t.Fatal(err)
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	for _, entry := range entries {
		private := filepath.Join(dir, entry.Name())
		if !bytes.Contains(argv, []byte(private+"/")) {
			continue
		}
		for _, s := range sockets {
			info, err := os.Stat(filepath.Join(private, s))
			if err != nil || info.Mode()&os.ModeSocket == 0 {
				t.Fatalf("missing %s socket: %v", s, err)
			}
		}
		return qemuProcess{pid, private}
	}
	t.Fatalf("QEMU %s has no socket directory in %s", pid, dir)
	return qemuProcess{}
}

func checkReleased(t *testing.T, dir string, p qemuProcess) {
	t.Helper()
	if !p.gone() {
		t.Errorf("expected QEMU and sockets reaped: %+v", p)
	}
	if entries, err := os.ReadDir(dir); err != nil || len(entries) != 0 {
		t.Errorf("private socket directory not cleared: %v %v", entries, err)
	}
}
