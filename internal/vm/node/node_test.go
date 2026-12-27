package node

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json"
	"encoding/pem"
	"errors"
	"io"
	"math/big"
	"net"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/wals5/scaletozero/internal/vm/guest"
)

func TestLaunchArguments(t *testing.T) {
	dir := t.TempDir()
	local := Local{Kernel: "kernel", Initrd: "initrd", Accel: "tcg"}
	spec := Spec{ID: "w1", UID: "uid", MAC: "02:11:22:33:44:55", CPUs: 4, MemoryMiB: 512, Incoming: true,
		Guest: guest.Config{ID: "w1", Token: "only-in-fwcfg", Args: []string{"-drive", "literal guest argument"}}}
	args, err := local.args(dir, spec)
	if err != nil {
		t.Fatal(err)
	}
	for _, element := range []string{"tcg,thread=multi", "-S", "-incoming", "defer", "-only-migratable", "virtio-balloon-pci,deflate-on-oom=on,free-page-reporting=on", "512M", "4", "name=opt/stz/config,file=" + dir + "/config"} {
		if !slices.Contains(args, element) {
			t.Errorf("missing %q", element)
		}
	}
	if slices.Contains(args, "-drive") || strings.Contains(strings.Join(args, " "), spec.Guest.Token) {
		t.Fatal("guest fields used as QEMU arguments")
	}
	info, err := os.Stat(dir + "/config")
	if err != nil || info.Mode().Perm() != 0600 {
		t.Fatal("unsafe guest file")
	}
	data, err := os.ReadFile(dir + "/config")
	var saved guest.Config
	if err != nil || json.Unmarshal(data, &saved) != nil || saved.Token != spec.Guest.Token || !slices.Equal(saved.Args, spec.Guest.Args) {
		t.Fatal("invalid guest configuration")
	}
	for _, tc := range []struct {
		accel    string
		cpus     int
		incoming bool
		want     string
	}{
		{"tcg", 2, false, "tcg,thread=single"},
		{"tcg", 1, true, "tcg,thread=single"},
		{"kvm", 2, true, "kvm"},
	} {
		local.Accel, spec.CPUs, spec.Incoming = tc.accel, tc.cpus, tc.incoming
		args, err := local.args(dir, spec)
		if err != nil || !slices.Contains(args, tc.want) {
			t.Errorf("accelerator %+v: %v %v", tc, args, err)
		}
	}
	spec.MAC += ",addr=0"
	if _, err := local.args(dir, spec); err == nil {
		t.Fatal("accepted device options in MAC")
	}
}

// One short-lived self-signed test identity for both ends of this loopback test.
func certificate(t *testing.T) (string, string) {
	t.Helper()
	pub, key, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	template := &x509.Certificate{SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "node-test"},
		NotBefore: time.Now().Add(-time.Minute), NotAfter: time.Now().Add(time.Hour),
		IPAddresses: []net.IP{net.ParseIP("127.0.0.1")}, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth, x509.ExtKeyUsageServerAuth}}
	der, err := x509.CreateCertificate(rand.Reader, template, template, pub, key)
	if err != nil {
		t.Fatal(err)
	}
	pk, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	write := func(name string, body []byte) string {
		path := dir + "/" + name
		if err := os.WriteFile(path, pem.EncodeToMemory(&pem.Block{Type: name, Bytes: body}), 0600); err != nil {
			t.Fatal(err)
		}
		return path
	}
	return write("CERTIFICATE", der), write("PRIVATE KEY", pk)
}

// Use real Unix sockets and the production stream implementation without QEMU.
type socketHost struct {
	dir     string
	started chan *machine
}

func (h socketHost) Launch(_ context.Context, s Spec) (Machine, error) {
	if s.UID != "uid" {
		return nil, errors.New("wrong UID")
	}
	ctx, cancel := context.WithCancel(context.Background())
	m := &machine{dir: h.dir, ctx: ctx, cancel: cancel, done: make(chan struct{})}
	go func() { <-ctx.Done(); close(m.done) }()
	h.started <- m
	return m, nil
}

func TestRemoteChannels(t *testing.T) {
	cert, key := certificate(t)
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	endpoint := "https://" + ln.Addr().String()
	h := socketHost{t.TempDir(), make(chan *machine, 1)}
	service, err := NewServer(h, cert, cert, key)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	done := make(chan error, 1)
	go func() { done <- service.Serve(ctx, ln) }()
	defer func() {
		cancel()
		select {
		case err := <-done:
			if err != nil {
				t.Fatal(err)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("server did not close")
		}
	}()
	if _, err := NewRemote("http://"+ln.Addr().String(), cert, cert, key); err == nil {
		t.Fatal("accepted HTTP")
	}
	other, _ := certificate(t)
	untrusted, err := NewRemote(endpoint, other, cert, key)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := untrusted.Launch(ctx, Spec{UID: "uid"}); err == nil {
		t.Fatal("accepted unknown node identity")
	}
	host, err := NewRemote(endpoint, cert, cert, key)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := host.(*remote).open(ctx, "/launch", map[string]bool{"unsupported": true}); !errors.Is(err, ErrInvalidSpec) {
		t.Fatal("unknown launch specification", err)
	}
	if _, err := host.Launch(ctx, Spec{UID: "reject"}); err == nil || errors.Is(err, ErrInvalidSpec) {
		t.Fatal("ordinary launch error reported as an invalid specification", err)
	}
	vm, err := host.Launch(ctx, Spec{UID: "uid"})
	if err != nil {
		t.Fatal(err)
	}
	local := <-h.started
	if _, err := vm.Dial(ctx, "../other"); err == nil {
		t.Fatal("arbitrary channel accepted")
	}
	for _, ch := range []string{QMP, Ethernet, Receive, Send} {
		t.Run(ch, func(t *testing.T) {
			var peer, client net.Conn
			var err error
			// Outgoing listens before QEMU connects. All other sockets are
			// provided by QEMU before the controller initiates the tunnel.
			if ch == Send {
				client, err = vm.Dial(ctx, ch)
				if err != nil {
					t.Fatal(err)
				}
				peer, err = net.Dial("unix", strings.TrimPrefix(vm.URI(ch), "unix:"))
			} else {
				server, err := net.Listen("unix", local.dir+"/"+ch)
				if err != nil {
					t.Fatal(err)
				}
				defer server.Close()
				client, err = vm.Dial(ctx, ch)
				if err != nil {
					t.Fatal(err)
				}
				peer, err = server.Accept()
				if err != nil {
					t.Fatal(err)
				}
			}
			if err != nil {
				t.Fatal(err)
			}
			defer peer.Close()
			defer client.Close()
			peer.SetDeadline(time.Now().Add(time.Second))
			client.SetDeadline(time.Now().Add(time.Second))
			check := func(dst, src net.Conn) {
				if _, err := io.WriteString(src, "payload"); err != nil {
					t.Fatal(err)
				}
				b := make([]byte, 7)
				if _, err := io.ReadFull(dst, b); err != nil || string(b) != "payload" {
					t.Fatalf("bad stream %q: %v", b, err)
				}
			}
			check(client, peer)
			check(peer, client)
			if ch == Send {
				payload := strings.Repeat("migration frame", 40000)
				go func() { io.WriteString(peer, payload); peer.Close() }()
				got, err := io.ReadAll(client)
				if err != nil || string(got) != payload {
					t.Fatalf("lost migration data or missing EOF: %d bytes, %v", len(got), err)
				}
			}
			if ch == Receive {
				if err := client.(*stream).CloseWrite(); err != nil {
					t.Fatal(err)
				}
				if _, err := peer.Read(make([]byte, 1)); err != io.EOF {
					t.Fatalf("receiver did not get EOF: %v", err)
				}
			}
		})
	}
	if err := vm.Close(); err != nil {
		t.Fatal(err)
	}
	select {
	case <-local.done:
	default:
		t.Fatal("premature shutdown acknowledgement")
	}

	// An unannounced disconnect must not leave a VM behind.
	orphan, err := host.Launch(ctx, Spec{UID: "uid"})
	if err != nil {
		t.Fatal(err)
	}
	local = <-h.started
	orphan.(*session).lease.Close()
	select {
	case <-local.done:
	case <-time.After(2 * time.Second):
		t.Fatal("orphaned machine")
	}

	// Stop the node while QEMU has yet to connect to the migration listener.
	last, err := host.Launch(ctx, Spec{UID: "uid"})
	if err != nil {
		t.Fatal(err)
	}
	local = <-h.started
	pending, err := last.Dial(ctx, Send)
	if err != nil {
		t.Fatal(err)
	}
	defer pending.Close()
	defer last.Close()
	cancel()
	select {
	case <-local.done:
	case <-time.After(2 * time.Second):
		t.Fatal("shutdown did not reap machine")
	}
	pending.SetReadDeadline(time.Now().Add(time.Second))
	if _, err := pending.Read(make([]byte, 1)); err == nil || errors.Is(err, os.ErrDeadlineExceeded) {
		t.Fatalf("pending stream still open: %v", err)
	}
}
