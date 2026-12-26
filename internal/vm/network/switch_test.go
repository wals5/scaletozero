package network

import (
	"bytes"
	"encoding/binary"
	"io"
	"net"
	"testing"
	"time"
)

func attach(t *testing.T, s *Switch) (*Port, net.Conn) {
	t.Helper()
	a, b := net.Pipe()
	t.Cleanup(func() { b.Close() })
	p, err := s.Prepare(a)
	if err != nil {
		t.Fatal(err)
	}
	b.SetDeadline(time.Now().Add(5 * time.Second))
	return p, b
}
func packet(b byte) []byte {
	frame := bytes.Repeat([]byte{b}, 64)
	binary.BigEndian.PutUint32(frame, 60)
	return frame
}

func exchange(t *testing.T, src, dst net.Conn, data []byte) {
	t.Helper()
	// Fragment header and payload, as a stream tunnel may.
	for _, part := range [][]byte{data[:1], data[1:12], data[12:]} {
		if _, err := src.Write(part); err != nil {
			t.Fatal(err)
		}
	}
	buf := make([]byte, len(data))
	if _, err := io.ReadFull(dst, buf); err != nil || !bytes.Equal(buf, data) {
		t.Fatalf("wrong frame %x: %v", buf, err)
	}
}

func TestSwitchFencesBothDirections(t *testing.T) {
	up, peer := net.Pipe()
	defer peer.Close()
	peer.SetDeadline(time.Now().Add(5 * time.Second))
	s := NewSwitch(up)
	defer s.Close()
	p, a := attach(t, s)
	if err := p.Commit(); err != nil {
		t.Fatal(err)
	}
	next, b := attach(t, s)
	busy, extra := net.Pipe()
	defer extra.Close()
	if _, err := s.Prepare(busy); err == nil {
		t.Fatal("accepted a third NIC")
	}
	if _, err := b.Write(packet(9)); err != nil {
		t.Fatal(err)
	}
	exchange(t, a, peer, packet(1))
	exchange(t, peer, a, packet(2))
	if err := next.Commit(); err != nil {
		t.Fatal(err)
	}
	if err := p.Commit(); err == nil {
		t.Fatal("stale cutover")
	}
	p.Abort()
	if _, err := a.Write(packet(9)); err == nil {
		t.Fatal("old NIC still open")
	}
	exchange(t, b, peer, packet(3))
	exchange(t, peer, b, packet(4))
	rollback, standby := attach(t, s)
	rollback.Abort()
	if _, err := standby.Write(packet(9)); err == nil {
		t.Fatal("aborted NIC still open")
	}
	if err := rollback.Commit(); err == nil {
		t.Fatal("committed aborted migration")
	}
	exchange(t, peer, b, packet(5))
	b.Close()
	select {
	case <-s.Done():
	case <-time.After(time.Second):
		t.Fatal("link loss ignored")
	}
	s.Close()
}

func TestRejectInvalidFrames(t *testing.T) {
	for _, size := range []uint32{0, 13, 65537, 0xffffffff} {
		if _, err := readFrame(bytes.NewReader(binary.BigEndian.AppendUint32(nil, size)), make([]byte, 65540)); err == nil {
			t.Fatal(size)
		}
	}
}

func TestCloseAndConcurrentCutover(t *testing.T) {
	for range 20 {
		up, peer := net.Pipe()
		s := NewSwitch(up)
		old, _ := attach(t, s)
		old.Commit()
		next, _ := attach(t, s)
		done := make(chan struct{})
		go func() { defer close(done); next.Commit(); s.Close() }()
		next.Abort()
		peer.Close()
		s.Close()
		<-done
	}
}

func TestGatewayValidationAndLaunchFailure(t *testing.T) {
	for _, ports := range [][]int{{Control}, {Resources}, {0}, {-1}, {65536}, {123, 123}} {
		if _, err := Open(t.Context(), "/bin/true", ports); err == nil {
			t.Fatal(ports)
		}
	}
	for _, binary := range []string{"/bin/false", "/nonexistent/qemu"} {
		if _, err := Open(t.Context(), binary, nil); err == nil {
			t.Fatalf("gateway with %s unexpectedly started", binary)
		}
	}
}
