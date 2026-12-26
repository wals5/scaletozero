//go:build vmtest

package vmruntime

import (
	"bufio"
	"context"
	"net"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/wals5/scaletozero/internal/protocol"
	"github.com/wals5/scaletozero/internal/testutil/vmnodes"
	"github.com/wals5/scaletozero/internal/vm/network"
)

// Drop a single launch connection while both VMs and their independent
// gateways are serving. The daemon itself must stay available.
func TestVMLeaseIsolation(t *testing.T) {
	qemu := recordQEMUPIDs(t)
	pair := vmnodes.Pair(t)
	a := pair.Nodes["a"]
	endpoint, disconnect := leaseRelay(t, a.Endpoint)
	pair.Hosts["a"] = pair.Client(t, endpoint)
	gatewayDir := t.TempDir()
	t.Setenv("TMPDIR", gatewayDir)
	cfg := Config{Hosts: pair.Hosts, Initial: "a", QEMU: qemu, Token: protocol.NewID(), CPUs: 1, MemoryMiB: 256,
		Ports: []int{8080}, Args: []string{"--listen=:9090", "--", "/object-worker", "--root=/tmp"}}
	r, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
	defer cancel()
	first, err := r.Create(ctx, "first")
	if err != nil {
		t.Fatal(err)
	}
	firstVM := checkProcess(t, a.PID, a.Dir, "net", "qmp")
	firstGW := checkProcess(t, os.Getpid(), gatewayDir, "ethernet")
	second, err := r.Create(ctx, "second")
	if err != nil {
		t.Fatal(err)
	}
	secondVM := checkProcess(t, a.PID, a.Dir, "net", "qmp")
	secondGW := checkProcess(t, os.Getpid(), gatewayDir, "ethernet")
	g1, g2 := r.vms[first.ID].gw, r.vms[second.ID].gw
	if first.UID == second.UID {
		t.Fatal("worker UIDs collided")
	}
	ports := []int{network.Control, network.Resources, 8080}
	seen := map[string]bool{}
	for _, g := range []*network.Gateway{g1, g2} {
		for _, p := range ports {
			addr := g.Address(p)
			if addr == "" || seen[addr] {
				t.Fatalf("missing or shared host listener for %d: %s", p, addr)
			}
			seen[addr] = true
		}
	}
	if err := poll(ctx, func() (bool, error) {
		one, _ := r.worker.Status(ctx, first)
		two, _ := r.worker.Status(ctx, second)
		return one.Phase == protocol.Ready && two.Phase == protocol.Ready, nil
	}); err != nil {
		t.Fatal("two guest readiness:", err)
	}

	if err := r.CancelPending(ctx, second); err == nil {
		t.Fatal("withdrawal must reject direct forwards")
	}

	conn, err := net.DialTimeout("tcp", g2.Address(network.Control), 3*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	probe := sessionProbe{conn, bufio.NewReader(conn), second.ID, cfg.Token}
	if err := probe.check(); err != nil {
		t.Fatal(err)
	}

	disconnect()
	reap, stop := context.WithTimeout(ctx, 10*time.Second)
	defer stop()
	if err := poll(reap, func() (bool, error) {
		info := r.Inventory()
		return len(info) == 2 && info[0].UID == first.UID && info[0].Exited && !info[1].Exited && firstVM.gone(), nil
	}); err != nil {
		t.Fatalf("orphan was not reaped before delete: %+v %v", r.Inventory(), err)
	}
	deleteAfterDisconnect(t, ctx, r, first)
	if !firstGW.gone() {
		t.Fatal("lost lease retained its gateway")
	}
	info := r.Inventory()
	if len(info) != 1 || info[0].UID != second.UID || info[0].Exited || info[0].Host != "a" {
		t.Fatalf("unrelated worker affected: %+v", info)
	}
	for _, p := range ports {
		checkPortClosed(t, g1.Address(p))
		c, err := net.DialTimeout("tcp", g2.Address(p), time.Second)
		if err != nil {
			t.Fatalf("lost unrelated port %d: %v", p, err)
		}
		c.Close()
	}
	if err := probe.check(); err != nil {
		t.Fatal("unrelated TCP session:", err)
	}
	if got, err := r.Resources(ctx, second.ID, second.UID); err != nil || got.Size != (Size{1, 256}) {
		t.Fatalf("surviving resources: %+v %v", got, err)
	}
	t.Log("only the orphan was reaped, the other guest retained its UID, ports and TCP session")

	if err := r.Close(); err != nil || len(r.Inventory()) != 0 {
		t.Fatal("close survivor:", err)
	}
	checkReleased(t, gatewayDir, secondGW)
	checkReleased(t, a.Dir, secondVM)
	for _, p := range ports {
		checkPortClosed(t, g2.Address(p))
	}
}

// Forward TLS without terminating it. The first connection to this fresh
// endpoint is the launch lease. All later streams stay independent.
func leaseRelay(t *testing.T, endpoint string) (string, func()) {
	t.Helper()
	ln, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	first := make(chan net.Conn, 1)
	stopped := make(chan struct{})
	go func() {
		defer close(stopped)
		var streams []func()
		defer func() {
			for _, stop := range streams {
				stop()
			}
		}()
		for {
			client, err := ln.Accept()
			if err != nil {
				return
			}
			server, err := net.DialTimeout("tcp", strings.TrimPrefix(endpoint, "https://"), 3*time.Second)
			if err != nil {
				client.Close()
				return
			}
			if len(streams) == 0 {
				first <- client
			}
			streams = append(streams, bridge(client, server))
		}
	}()
	t.Cleanup(func() { ln.Close(); <-stopped })
	return "https://" + ln.Addr().String(), func() {
		select {
		case lease := <-first:
			if err := lease.Close(); err != nil {
				t.Fatal(err)
			}
		default:
			t.Fatal("no launch lease to drop")
		}
	}
}
