//go:build vmtest

// Package vmnodes starts private, mutually authenticated VM nodes for integration tests.
package vmnodes

import (
	"bufio"
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json"
	"encoding/pem"
	"errors"
	"math/big"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/wals5/scaletozero/internal/vm/node"
)

type Cluster struct {
	RegistryPath  string
	Hosts         map[string]node.Host
	Nodes         map[string]*Daemon
	ca, cert, key string
}

// Client uses the test controller's identity, including through a local TCP relay.
func (c *Cluster) Client(t *testing.T, endpoint string) node.Host {
	t.Helper()
	h, err := node.NewRemote(endpoint, c.ca, c.cert, c.key)
	if err != nil {
		t.Fatal(err)
	}
	return h
}

// Daemon is owned by this test. Stop sends SIGTERM and waits for reaping.
type Daemon struct {
	Dir      string
	PID      int
	Endpoint string
	Stop     func()
}

// Start returns an absolute --vm-hosts registry path for the controller.
func Start(t *testing.T) string {
	t.Helper()
	return Pair(t).RegistryPath
}

// Pair always starts its own daemons, even if external test hosts are set.
// Callers exercising node loss must never stop user-provided services.
func Pair(t *testing.T) *Cluster {
	t.Helper()
	return PairWithInitrd(t, "../../bin/vm/initramfs.cpio.gz")
}

// PairWithInitrd supplies both private daemons with the same test guest.
func PairWithInitrd(t *testing.T, initrd string) *Cluster {
	t.Helper()
	return PairWithInitrdAndCapacity(t, initrd, 0, 0)
}

// PairWithCapacity starts two real daemons with identical admission budgets.
func PairWithCapacity(t *testing.T, cpus, memoryMiB int) *Cluster {
	t.Helper()
	return PairWithInitrdAndCapacity(t, "../../bin/vm/initramfs.cpio.gz", cpus, memoryMiB)
}

// PairWithInitrdAndCapacity runs a custom guest under a per-daemon budget.
func PairWithInitrdAndCapacity(t *testing.T, initrd string, cpus, memoryMiB int) *Cluster {
	t.Helper()
	// Keep QEMU's private Unix socket names short even in nested tests.
	tmp, err := os.MkdirTemp("", "stz-nodes-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := os.RemoveAll(tmp); err != nil {
			t.Error(err)
		}
	})
	dir, err := filepath.Abs(tmp)
	if err != nil {
		t.Fatal(err)
	}
	ca, server, client := nodeCertificates(t, dir)
	accel := os.Getenv("STZ_TEST_ACCEL")
	if accel == "" {
		accel = "tcg"
	}
	qemu := os.Getenv("STZ_TEST_QEMU")
	if qemu == "" {
		qemu = "qemu-system-x86_64"
	}

	c := &Cluster{
		RegistryPath: filepath.Join(dir, "hosts.json"),
		Hosts:        make(map[string]node.Host),
		Nodes:        make(map[string]*Daemon),
		ca:           ca, cert: client + ".crt", key: client + ".key",
	}
	endpoints := make(map[string]string)
	for _, name := range []string{"a", "b"} {
		args := []string{"--listen=127.0.0.1:0",
			"--ca=" + ca, "--cert=" + server + ".crt", "--key=" + server + ".key",
			"--kernel=../../bin/vm/bzImage", "--initrd=" + initrd,
			"--accel=" + accel, "--qemu=" + qemu}
		if cpus != 0 || memoryMiB != 0 {
			args = append(args, "--capacity-cpus="+strconv.Itoa(cpus), "--capacity-memory-mib="+strconv.Itoa(memoryMiB))
		}
		d := startNodeDaemon(t, filepath.Join(dir, name), args...)
		checkNodeAuth(t, d.Endpoint, ca, server, client)
		c.Nodes[name] = d
		c.Hosts[name] = c.Client(t, d.Endpoint)
		endpoints[name] = d.Endpoint
	}
	data, err := json.Marshal(map[string]any{
		"initial": "a", "nodes": endpoints, "ca": c.ca, "cert": c.cert, "key": c.key,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(c.RegistryPath, data, 0600); err != nil {
		t.Fatal(err)
	}
	return c
}

func startNodeDaemon(t *testing.T, dir string, args ...string) *Daemon {
	t.Helper()
	name := filepath.Base(dir)
	if err := os.Mkdir(dir, 0700); err != nil {
		t.Fatal(err)
	}
	// Keep nodes alive until later-registered VM cleanups have finished.
	ctx, cancel := context.WithCancel(context.Background())
	cmd := exec.CommandContext(ctx, "../../bin/vm-node", args...)
	cmd.Env = append(os.Environ(), "TMPDIR="+dir)
	cmd.Cancel = func() error { return cmd.Process.Signal(syscall.SIGTERM) }
	cmd.WaitDelay = 5 * time.Second
	var console bytes.Buffer
	cmd.Stderr = &console
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		cancel()
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		cancel()
		t.Fatal(err)
	}
	stop := sync.OnceFunc(func() {
		cancel()
		if err := cmd.Wait(); err != nil && !errors.Is(err, context.Canceled) {
			t.Errorf("node %s exit: %v", name, err)
		}
		if t.Failed() {
			t.Logf("node %s console:\n%s", name, console.String())
		}
	})
	t.Cleanup(stop)
	ready := make(chan string, 1)
	go func() {
		line, _ := bufio.NewReader(stdout).ReadString('\n')
		ready <- strings.TrimSpace(line)
	}()
	select {
	case endpoint := <-ready:
		if !strings.HasPrefix(endpoint, "https://127.0.0.1:") {
			t.Fatalf("node %s did not report an HTTPS endpoint: %q", name, endpoint)
		}
		return &Daemon{Dir: dir, PID: cmd.Process.Pid, Endpoint: endpoint, Stop: stop}
	case <-time.After(10 * time.Second):
		t.Fatalf("node %s startup timed out", name)
		return nil
	}
}

func checkNodeAuth(t *testing.T, endpoint, ca, server, client string) {
	t.Helper()
	roots := x509.NewCertPool()
	data, err := os.ReadFile(ca)
	if err != nil || !roots.AppendCertsFromPEM(data) {
		t.Fatalf("load test CA: %v", err)
	}
	// The server certificate chains to the same CA but has the wrong role.
	for _, identity := range []string{client, "", server} {
		config := &tls.Config{RootCAs: roots}
		if identity != "" {
			pair, err := tls.LoadX509KeyPair(identity+".crt", identity+".key")
			if err != nil {
				t.Fatal(err)
			}
			config.Certificates = []tls.Certificate{pair}
		}
		h := &http.Client{Timeout: 5 * time.Second, Transport: &http.Transport{
			TLSClientConfig: config, DisableKeepAlives: true,
		}}
		resp, err := h.Get(endpoint + "/healthz")
		if err == nil {
			resp.Body.Close()
			if identity != client || resp.StatusCode != http.StatusOK {
				t.Fatalf("unexpected health response for %q: %s", identity, resp.Status)
			}
		} else if identity == client || !strings.Contains(err.Error(), "remote error: tls:") {
			t.Fatalf("unexpected health error for %q: %v", identity, err)
		}
	}
}

func nodeCertificates(t *testing.T, dir string) (caFile, server, client string) {
	t.Helper()
	write := func(path, kind string, data []byte, err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, pem.EncodeToMemory(&pem.Block{Type: kind, Bytes: data}), 0600); err != nil {
			t.Fatal(err)
		}
	}
	now := time.Now()
	ca := &x509.Certificate{
		SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "vmtest"},
		NotBefore: now.Add(-time.Minute), NotAfter: now.Add(time.Hour),
		BasicConstraintsValid: true, IsCA: true, KeyUsage: x509.KeyUsageCertSign,
	}
	pub, key, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	caFile = filepath.Join(dir, "ca.crt")
	data, err := x509.CreateCertificate(rand.Reader, ca, ca, pub, key)
	write(caFile, "CERTIFICATE", data, err)
	server, client = filepath.Join(dir, "server"), filepath.Join(dir, "controller")
	for i, path := range []string{server, client} {
		leaf := &x509.Certificate{
			SerialNumber: big.NewInt(int64(i + 2)), Subject: pkix.Name{CommonName: filepath.Base(path)},
			NotBefore: ca.NotBefore, NotAfter: ca.NotAfter, KeyUsage: x509.KeyUsageDigitalSignature,
			ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth},
		}
		if path == server {
			leaf.ExtKeyUsage = []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}
			leaf.IPAddresses = []net.IP{net.ParseIP("127.0.0.1")}
		}
		public, private, err := ed25519.GenerateKey(rand.Reader)
		if err != nil {
			t.Fatal(err)
		}
		der, err := x509.CreateCertificate(rand.Reader, leaf, ca, public, key)
		write(path+".crt", "CERTIFICATE", der, err)
		der, err = x509.MarshalPKCS8PrivateKey(private)
		write(path+".key", "PRIVATE KEY", der, err)
	}
	return caFile, server, client
}

// RecordQEMUPIDs records only QEMUs launched by this test. exec preserves the PID, and
// each node (and the gateway) has its own private temporary directory.
func RecordQEMUPIDs(t *testing.T) string {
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

// ReadPID consumes the last recorded QEMU PID in a daemon or gateway directory.
func ReadPID(t *testing.T, dir string) string {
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
