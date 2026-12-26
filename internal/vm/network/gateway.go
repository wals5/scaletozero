package network

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"syscall"
	"time"
)

const (
	Control   = 9090
	Resources = 9091
)

// Gateway runs a NIC-less userspace Ethernet hub and IP stack. Its host
// listeners, NAT mappings and DNS remain in place for the worker lifetime.
type Gateway struct {
	*Switch
	ports   map[int]string
	process *os.Process
	exited  chan struct{}
	dir     string
	once    sync.Once
}

func (g *Gateway) Address(guestPort int) string { return g.ports[guestPort] }

func Open(ctx context.Context, qemu string, extra []int) (*Gateway, error) {
	ports := append([]int{Control, Resources}, extra...)
	forward := map[int]string{}
	var held []net.Listener
	for _, port := range ports {
		if port <= 0 || port > 65535 || forward[port] != "" {
			return nil, fmt.Errorf("invalid or duplicate guest port %d", port)
		}
		forward[port] = "pending"
	}
	for _, port := range ports {
		ln, err := net.Listen("tcp4", "127.0.0.1:0")
		if err != nil {
			for _, l := range held {
				l.Close()
			}
			return nil, err
		}
		held = append(held, ln)
		forward[port] = ln.Addr().String()
	}
	// Only QEMU can bind the actual hostfwd sockets. It fails startup if
	// another process takes a port between reservation and exec.
	for _, ln := range held {
		ln.Close()
	}
	dir, err := os.MkdirTemp("", "stz-gw-")
	if err != nil {
		return nil, err
	}
	g := &Gateway{ports: forward, dir: dir, exited: make(chan struct{})}
	socket := filepath.Join(dir, "ethernet")
	opts := []string{"user", "id=ip", "ipv6=off", "net=10.0.2.0/24", "host=10.0.2.2", "dns=10.0.2.3"}
	for _, port := range ports {
		opts = append(opts, fmt.Sprintf("hostfwd=tcp:%s-10.0.2.15:%d", forward[port], port))
	}
	cmd := exec.Command(qemu, "-machine", "none,accel=tcg", "-nodefaults", "-display", "none", "-monitor", "none",
		"-netdev", strings.Join(opts, ","), "-netdev", "hubport,id=p0,hubid=0,netdev=ip",
		"-netdev", "stream,id=wire,server=on,addr.type=unix,addr.path="+strings.ReplaceAll(socket, ",", ",,"),
		"-netdev", "hubport,id=p1,hubid=0,netdev=wire")
	var log strings.Builder
	cmd.Stderr = &log
	cmd.SysProcAttr = &syscall.SysProcAttr{Pdeathsig: syscall.SIGKILL}
	launched := make(chan error, 1)
	go func() {
		// Linux ties the parent-death signal to the spawning thread.
		runtime.LockOSThread()
		defer runtime.UnlockOSThread()
		defer close(g.exited)
		err := cmd.Start()
		launched <- err
		if err == nil {
			_ = cmd.Wait()
		}
	}()
	if err := <-launched; err != nil {
		os.RemoveAll(dir)
		return nil, err
	}
	g.process = cmd.Process
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	for {
		var dial net.Dialer
		conn, err := dial.DialContext(ctx, "unix", socket)
		if err == nil {
			g.Switch = NewSwitch(conn)
			return g, nil
		}
		select {
		case <-ctx.Done():
			g.Close()
			return nil, ctx.Err()
		case <-g.exited:
			g.Close()
			return nil, errors.New("network gateway exited: " + strings.TrimSpace(log.String()))
		case <-time.After(20 * time.Millisecond):
		}
	}
}

func (g *Gateway) Close() {
	g.once.Do(func() {
		if g.Switch != nil {
			g.Switch.Close()
		}
		_ = g.process.Kill()
		<-g.exited
		_ = os.RemoveAll(g.dir)
	})
}
