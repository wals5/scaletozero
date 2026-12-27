//go:build vmtest

package vmruntime

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/wals5/scaletozero/internal/protocol"
	"github.com/wals5/scaletozero/internal/runtime"
	"github.com/wals5/scaletozero/internal/vm/node"
)

// The supervisor may answer an independent probe while the VM runtime
// still owns the boot operation. Wait for both before changing the guest.
func waitForBoot(ctx context.Context, r *Runtime, guest runtime.Instance) error {
	return poll(ctx, func() (bool, error) {
		for _, vm := range r.Inventory() {
			if vm.UID != guest.UID {
				continue
			}
			if vm.Exited {
				return false, fmt.Errorf("guest %s exited during boot", guest.ID)
			}
			if vm.Operation != "" {
				return false, nil
			}
			s, err := r.worker.Status(ctx, guest)
			return err == nil && s.Phase == protocol.Ready && !s.AdmissionBlocked, nil
		}
		return false, fmt.Errorf("guest %s disappeared during boot", guest.ID)
	})
}

// No reconnect is possible on this path. A raw TCP socket must carry every
// HTTP exchange before, during and after moving the guest between daemons.
type sessionProbe struct {
	net.Conn
	reader    *bufio.Reader
	id, token string
}

func (p *sessionProbe) check() error {
	p.SetDeadline(time.Now().Add(20 * time.Second))
	_, err := fmt.Fprintf(p.Conn, "GET /status HTTP/1.1\r\nHost: worker\r\nAuthorization: Bearer %s\r\nX-Worker-ID: %s\r\n\r\n", p.token, p.id)
	if err != nil {
		return err
	}
	res, err := http.ReadResponse(p.reader, nil)
	if err != nil {
		return err
	}
	defer res.Body.Close()
	var s protocol.Status
	b, err := io.ReadAll(res.Body)
	if err != nil || res.StatusCode != 200 || json.Unmarshal(b, &s) != nil || s.ID != p.id || s.Phase != protocol.Ready {
		return fmt.Errorf("bad probe response: %q (%v)", b, err)
	}
	return nil
}

func TestLiveMigration(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 100*time.Second)
	defer cancel()
	nodes := startNodes(t)
	fault := &faultHost{Host: nodes["b"]}
	nodes["fault"] = fault
	lost := &faultHost{Host: nodes["b"], dropStatus: true}
	nodes["b"] = lost
	task := protocol.Task{ID: "migration", Attempt: protocol.NewID(), Input: "inputs/large"}
	task.Output = protocol.OutputKey(task.ID, task.Attempt)
	store := newTransfer(t, task)
	qemu := os.Getenv("STZ_TEST_QEMU")
	if qemu == "" {
		qemu = "qemu-system-x86_64"
	}
	cfg := Config{Hosts: nodes, Initial: "a", QEMU: qemu, CPUs: 2, MemoryMiB: 512, Token: protocol.NewID(),
		Args: []string{"--listen=:9090", "--", "/object-worker"},
		Env: []string{"STZ_S3_ENDPOINT=" + strings.Replace(store.URL, "127.0.0.1", "10.0.2.2", 1), "STZ_S3_BUCKET=stz-tests",
			"AWS_ACCESS_KEY_ID=fixture", "AWS_SECRET_ACCESS_KEY=fixture-secret"}}
	r, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	w, err := r.Create(ctx, "migration-test")
	if err != nil {
		t.Fatal(err)
	}
	ready, stop := context.WithTimeout(ctx, 40*time.Second)
	defer stop()
	err = waitForBoot(ready, r, w)
	if err != nil {
		t.Fatal("guest readiness:", err)
	}
	t.Log("guest ready on a", w.URL)
	addr := strings.TrimPrefix(w.URL, "http://")
	conn, err := net.DialTimeout("tcp", addr, 3*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	probe := sessionProbe{conn, bufio.NewReader(conn), w.ID, cfg.Token}
	if err := probe.check(); err != nil {
		t.Fatal(err)
	}
	for _, size := range []Size{{1, 384}, {2, 512}, {1, 384}} {
		now, err := r.Resize(ctx, w.ID, w.UID, size)
		if err != nil || now.Size != size {
			t.Fatalf("resize %+v: %+v %v", size, now, err)
		}
		t.Logf("observed %+v", now)
	}
	// Interrupt the RAM stream after pre-copy has started. The source
	// must retain the NIC and the guest must still accept the same socket.
	broken, stopBroken := context.WithTimeout(ctx, 10*time.Second)
	err = r.Migrate(broken, w.ID, w.UID, "fault")
	stopBroken()
	if err == nil || !fault.triggered.Load() || errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("failed to exercise pre-copy rollback: %v", err)
	}
	if got := r.Inventory()[0]; got.Host != "a" || got.Operation != "" || got.Exited || got.LastMigration != nil {
		t.Fatal(got)
	}
	if err := probe.check(); err != nil {
		t.Fatal("source connection lost on rollback", err)
	}
	t.Log("interrupted pre-copy rolled back on original TCP connection")
	result := make(chan error, 1)
	go func() {
		res, err := r.worker.Work(ctx, w, task)
		if err == nil && (res.Bytes != int64(len(store.expected)) || res.Output != task.Output) {
			err = fmt.Errorf("invalid job result %+v", res)
		}
		result <- err
	}()
	select {
	case <-store.started:
	case err := <-result:
		t.Fatalf("work ended before transfer: %v", err)
	case <-time.After(20 * time.Second):
		t.Fatal("no object upload")
	}
	if _, err := r.Resize(ctx, w.ID, w.UID, Size{1, 320}); !errors.Is(err, ErrConflict) {
		t.Fatal("busy memory reclaim", err)
	}
	store.move(t, r, w, &probe, "b")
	if !lost.triggered.Load() {
		t.Fatal("did not interrupt the monitor after cont")
	}
	if got, err := r.Resources(ctx, w.ID, w.UID); err != nil || got.Size != (Size{1, 384}) {
		t.Fatal("resources changed after migration", got, err)
	}
	store.unblock()
	select {
	case err := <-result:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(25 * time.Second):
		t.Fatal("transfer did not finish")
	}
	if store.gets.Load() != 1 || store.puts.Load() != 1 || !store.valid.Load() {
		t.Fatalf("object connection replay or corruption: GET %d PUT %d valid %t", store.gets.Load(), store.puts.Load(), store.valid.Load())
	}
	store.move(t, r, w, &probe, "a")
	if err := probe.check(); err != nil {
		t.Fatal(err)
	}
	conn.Close()
	if err := r.worker.Drain(ctx, w); err != nil {
		t.Fatal(err)
	}
	if err := r.worker.Terminate(ctx, w); err != nil {
		t.Fatal(err)
	}
	if err := poll(ctx, func() (bool, error) { list, err := r.List(ctx); return list[0].Exited, err }); err != nil {
		t.Fatal(err)
	}
	// Pause node reaping and observe the public inventory concurrently.
	reaping := make(chan struct{})
	release := make(chan struct{})
	m := r.vms[w.ID]
	m.running = &waitForReap{Machine: m.running, started: reaping, release: release}
	deleted := make(chan error, 1)
	go func() { deleted <- r.Delete(ctx, w) }()
	select {
	case <-reaping:
		info := r.Inventory()
		close(release)
		if len(info) != 1 || info[0].Operation != "release" || !info[0].Exited {
			t.Fatalf("lost UID before cleanup: %+v", info)
		}
	case <-time.After(10 * time.Second):
		close(release)
		t.Fatal("cleanup did not reach node")
	}
	if err := <-deleted; err != nil {
		t.Fatal(err)
	}
	if len(r.Inventory()) != 0 {
		t.Fatal("worker retained after cleanup")
	}
	if c, err := net.DialTimeout("tcp", addr, time.Second); err == nil {
		c.Close()
		t.Fatal("gateway still listening")
	}
	t.Log("single TCP connection survived both moves, object verified, gateway released")
}

type transfer struct {
	*httptest.Server
	expected         []byte
	started, release chan struct{}
	once             sync.Once
	gets, puts       atomic.Int32
	valid            atomic.Bool
}

func (s *transfer) unblock() { s.once.Do(func() { close(s.release) }) }

func (s *transfer) move(t *testing.T, r *Runtime, w runtime.Instance, p *sessionProbe, target string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	ch := make(chan error, 1)
	start := time.Now()
	go func() { ch <- r.Migrate(ctx, w.ID, w.UID, target) }()
	var worst time.Duration
	for n := 1; ; n++ {
		now := time.Now()
		if err := p.check(); err != nil {
			t.Fatalf("session interrupted on request %d: %v", n, err)
		}
		worst = max(worst, time.Since(now))
		select {
		case err := <-ch:
			if err != nil {
				t.Fatalf("move to %s: %v", target, err)
			}
			if info := r.Inventory()[0]; info.Host != target || info.UID != w.UID {
				t.Fatal(info)
			}
			t.Logf("moved to %s in %s with %d probes, longest HTTP exchange %s", target, time.Since(start), n, worst)
			return
		case <-ctx.Done():
			t.Fatal("migration timed out")
		case <-time.After(20 * time.Millisecond):
		}
	}
}

// Hold both S3 streams open across cutover. Check bytes and invocation
// counts independently of the controller's job state.
func newTransfer(t *testing.T, task protocol.Task) *transfer {
	input := bytes.Repeat([]byte("stateful sockets, stateless compute.\n"), 65536)
	s := &transfer{started: make(chan struct{}), release: make(chan struct{}), expected: bytes.ToUpper(input)}
	s.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("ETag", `"fixture"`)
		switch r.Method + " " + r.URL.Path {
		case "GET /stz-tests/" + task.Input:
			s.gets.Add(1)
			w.Header().Set("Last-Modified", time.Now().UTC().Format(http.TimeFormat))
			w.Header().Set("Content-Length", strconv.Itoa(len(input)))
			for i := 0; i < len(input); {
				if i == 1<<20 {
					select {
					case <-s.release:
					case <-r.Context().Done():
						return
					}
				}
				end := min(len(input), i+16384)
				if _, err := w.Write(input[i:end]); err != nil {
					return
				}
				i = end
				if i < 1<<20 {
					time.Sleep(15 * time.Millisecond)
				}
			}
		case "PUT /stz-tests/" + task.Output:
			first := s.puts.Add(1) == 1
			var body io.Reader = r.Body
			if r.Header.Get("X-Amz-Decoded-Content-Length") != "" {
				body = httputil.NewChunkedReader(body)
			}
			prefix := make([]byte, 1024)
			if _, err := io.ReadFull(body, prefix); err != nil {
				http.Error(w, "no data", 400)
				return
			}
			if first {
				close(s.started)
			}
			rest, err := io.ReadAll(io.LimitReader(body, int64(len(input))+1))
			if err != nil || !bytes.Equal(append(prefix, rest...), s.expected) {
				http.Error(w, "corrupt transfer", 400)
				return
			}
			s.valid.Store(true)
			w.WriteHeader(200)
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(func() { s.unblock(); s.Close() })
	return s
}

// faultHost interrupts either pre-copy or the first status check after cont.
type faultHost struct {
	node.Host
	triggered  atomic.Bool
	dropStatus bool
}

func (f *faultHost) Launch(ctx context.Context, spec node.Spec) (node.Machine, error) {
	m, err := f.Host.Launch(ctx, spec)
	if err != nil {
		return nil, err
	}
	return &faultMachine{m, f}, nil
}

type faultMachine struct {
	node.Machine
	fault *faultHost
}

func (f *faultMachine) Dial(ctx context.Context, channel string) (net.Conn, error) {
	c, err := f.Machine.Dial(ctx, channel)
	if err != nil {
		return nil, err
	}
	if f.fault.dropStatus && channel == node.QMP {
		return &loseStatus{Conn: c, triggered: &f.fault.triggered}, nil
	}
	if !f.fault.dropStatus && channel == node.Receive {
		return &cutAfter{c, 1 << 20, &f.fault.triggered}, nil
	}
	return c, nil
}

type loseStatus struct {
	net.Conn
	triggered *atomic.Bool
	continued bool
}

func (c *loseStatus) Write(p []byte) (int, error) {
	if c.continued && bytes.Contains(p, []byte("\"query-status\"")) && c.triggered.CompareAndSwap(false, true) {
		return 0, io.ErrClosedPipe
	}
	c.continued = bytes.Contains(p, []byte("\"cont\""))
	return c.Conn.Write(p)
}

type cutAfter struct {
	net.Conn
	remaining int
	triggered *atomic.Bool
}

func (f *cutAfter) Write(b []byte) (int, error) {
	if f.remaining <= 0 {
		f.triggered.Store(true)
		return 0, io.ErrClosedPipe
	}
	n, err := f.Conn.Write(b)
	f.remaining -= n
	return n, err
}

type waitForReap struct {
	node.Machine
	started, release chan struct{}
}

func (m *waitForReap) Close() error {
	close(m.started)
	<-m.release
	return m.Machine.Close()
}
