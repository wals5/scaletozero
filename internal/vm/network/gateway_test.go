//go:build vmtest

package network

import (
	"encoding/hex"
	"net"
	"os"
	"testing"
	"time"
)

// Exercise the real userspace router and its persistent layer-2 identity.
// No guest image or elevated host privileges are needed here.
func TestForwardAndRelease(t *testing.T) {
	qemu := os.Getenv("STZ_TEST_QEMU")
	if qemu == "" {
		qemu = "qemu-system-x86_64"
	}
	g, err := Open(t.Context(), qemu, []int{8080})
	if err != nil {
		t.Fatal(err)
	}
	defer g.Close()
	// Ethernet broadcast asking for the gateway MAC from our private link.
	arp, _ := hex.DecodeString("0000002affffffffffff525400abcdef08060001080006040001525400abcdef0a00020f0000000000000a000202")
	var mac string
	for range 3 {
		p, guest := attach(t, g.Switch)
		if err := p.Commit(); err != nil {
			t.Fatal(err)
		}
		if _, err := guest.Write(arp); err != nil {
			t.Fatal(err)
		}
		reply, err := readFrame(guest, make([]byte, 65540))
		if err != nil || len(reply) < 46 || reply[25] != 2 {
			t.Fatalf("bad ARP reply %x: %v", reply, err)
		}
		if mac != "" && mac != string(reply[10:16]) {
			t.Fatal("gateway identity changed")
		}
		mac = string(reply[10:16])
	}
	for _, port := range []int{Control, Resources, 8080} {
		conn, err := net.DialTimeout("tcp", g.Address(port), time.Second)
		if err != nil {
			t.Fatal(err)
		}
		conn.Close()
	}
	g.Close()
	for _, port := range []int{Control, Resources, 8080} {
		if c, err := net.DialTimeout("tcp", g.Address(port), time.Second); err == nil {
			c.Close()
			t.Fatal("listener leaked", port)
		}
	}
	if _, err := os.Stat(g.dir); !os.IsNotExist(err) {
		t.Fatal("socket directory leaked")
	}
}
