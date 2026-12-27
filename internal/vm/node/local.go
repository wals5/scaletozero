package node

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"syscall"
	"time"
)

const maxSpec = 128 << 10

type machine struct {
	dir    string
	ctx    context.Context
	cancel context.CancelFunc
	done   chan struct{}
	err    error // read only after done closes
}

// Validate checks the node-owned boot artifacts before accepting launches.
func (l Local) Validate() error {
	if l.Accel != "kvm" && l.Accel != "tcg" {
		return errors.New("accel must be kvm or tcg")
	}
	if l.Accel == "kvm" {
		f, err := os.OpenFile("/dev/kvm", os.O_RDWR, 0)
		if err != nil {
			return fmt.Errorf("KVM unavailable on VM host: %w", err)
		}
		f.Close()
	}
	if _, err := exec.LookPath(l.QEMU); err != nil {
		return err
	}
	for _, p := range []string{l.Kernel, l.Initrd} {
		f, err := os.Stat(p)
		if err != nil {
			return err
		}
		if !f.Mode().IsRegular() {
			return fmt.Errorf("%q is not a regular file", p)
		}
	}
	return nil
}

func (l Local) args(dir string, s Spec) ([]string, error) {
	mac, err := net.ParseMAC(s.MAC)
	if err != nil || len(mac) != 6 || mac[0]&1 != 0 {
		return nil, errors.New("expected a unicast Ethernet MAC")
	}
	if s.ID == "" || s.UID == "" || s.CPUs < 1 || s.CPUs > MaxCPUs || s.MemoryMiB < MinMemoryMiB || s.MemoryMiB > MaxMemoryMiB {
		return nil, errors.New("invalid machine identity or sizing")
	}
	if strings.ContainsAny(dir, ",\r\n") || len(dir)+len("/receive") >= 108 {
		return nil, errors.New("invalid VM socket directory")
	}
	cfg, err := json.Marshal(s.Guest)
	if err != nil || len(cfg) > maxSpec {
		return nil, errors.New("invalid guest configuration")
	}
	if err := os.WriteFile(dir+"/config", cfg, 0600); err != nil {
		return nil, err
	}
	accel := l.Accel
	if accel == "tcg" {
		// Serialize timer setup when booting Linux. On incoming guests let
		// vCPUs translate concurrently while the code cache is cold.
		accel = "tcg,thread=single"
		if s.Incoming && s.CPUs > 1 {
			accel = "tcg,thread=multi"
		}
	}
	args := []string{
		"-no-user-config", "-nodefaults", "-no-reboot", "-only-migratable",
		"-display", "none", "-serial", "stdio", "-monitor", "none",
		"-machine", "q35", "-accel", accel, "-cpu", "qemu64",
		"-smp", strconv.Itoa(s.CPUs), "-m", fmt.Sprintf("%dM", s.MemoryMiB),
		"-kernel", l.Kernel, "-initrd", l.Initrd, "-append", "console=ttyS0 panic=1",
		"-fw_cfg", "name=opt/stz/config,file=" + dir + "/config",
		"-qmp", "unix:" + dir + "/qmp,server=on,wait=off",
		"-netdev", "stream,id=nic,server=on,addr.type=unix,addr.path=" + dir + "/net",
		"-device", "virtio-net-pci,netdev=nic,mac=" + mac.String(),
		// Report freed pages (including the unpacked initrd's old pages)
		// so QEMU can discard them before it saves or transfers guest RAM.
		"-device", "virtio-balloon-pci,deflate-on-oom=on,free-page-reporting=on", "-device", "virtio-rng-pci",
	}
	if s.Incoming {
		args = append(args, "-incoming", "defer", "-S")
	}
	return args, nil
}

func (l Local) Launch(ctx context.Context, s Spec) (Machine, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := l.Validate(); err != nil {
		return nil, err
	}
	dir, err := os.MkdirTemp("", "stz-vm-")
	if err != nil {
		return nil, err
	}
	args, err := l.args(dir, s)
	if err != nil {
		os.RemoveAll(dir)
		return nil, err
	}
	lifetime, cancel := context.WithCancel(context.Background())
	m := &machine{dir: dir, ctx: lifetime, cancel: cancel, done: make(chan struct{})}
	cmd := exec.CommandContext(lifetime, l.QEMU, args...)
	cmd.Stdout, cmd.Stderr = os.Stderr, os.Stderr
	cmd.SysProcAttr = &syscall.SysProcAttr{Pdeathsig: syscall.SIGKILL}
	go func() {
		// Linux sends Pdeathsig on death of the creating thread.
		runtime.LockOSThread()
		defer runtime.UnlockOSThread()
		m.err = cmd.Run()
		cancel()
		os.RemoveAll(dir)
		close(m.done)
	}()
	ctx, stop := context.WithTimeout(ctx, 15*time.Second)
	defer stop()
	tick := time.NewTicker(10 * time.Millisecond)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			m.Close()
			return nil, ctx.Err()
		case <-m.done:
			if m.err != nil {
				return nil, fmt.Errorf("launch QEMU: %w", m.err)
			}
			return nil, errors.New("QEMU exited during launch")
		case <-tick.C:
			if socketExists(dir+"/qmp") && socketExists(dir+"/net") {
				return m, nil
			}
		}
	}
}

func socketExists(path string) bool {
	info, err := os.Stat(path)
	return err == nil && info.Mode()&os.ModeSocket != 0
}

func (m *machine) Close() error {
	m.cancel()
	<-m.done
	return nil
}

func (m *machine) URI(channel string) string {
	if channel != Send && channel != Receive {
		return ""
	}
	return "unix:" + filepath.Join(m.dir, channel)
}

func (m *machine) Dial(ctx context.Context, channel string) (net.Conn, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if m.ctx.Err() != nil {
		return nil, net.ErrClosed
	}
	switch channel {
	case QMP, Ethernet, Receive:
		return (&net.Dialer{}).DialContext(ctx, "unix", filepath.Join(m.dir, channel))
	case Send:
		// QEMU connects only after migrate is issued. Install the listener
		// synchronously, then attach the byte stream when the peer arrives.
		ln, err := net.Listen("unix", filepath.Join(m.dir, Send))
		if err != nil {
			return nil, err
		}
		a, b := net.Pipe()
		cancel := context.AfterFunc(m.ctx, func() { ln.Close(); b.Close() })
		go func() {
			defer cancel()
			conn, err := ln.Accept()
			ln.Close()
			if err != nil {
				b.Close()
				return
			}
			relay(b, conn)
		}()
		return &pending{Conn: a, ln: ln}, nil
	default:
		return nil, errors.New("unknown machine channel")
	}
}

type pending struct {
	net.Conn
	ln net.Listener
}

func (p *pending) Close() error {
	_ = p.ln.Close()
	return p.Conn.Close()
}

func relay(a, b net.Conn) {
	done := make(chan struct{})
	go func() {
		_, _ = io.Copy(a, b)
		a.Close()
		b.Close()
		close(done)
	}()
	_, _ = io.Copy(b, a)
	a.Close()
	b.Close()
	<-done
}
