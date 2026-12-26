// Package node launches single-use QEMU machines locally or on a trusted host.
package node

import (
	"context"
	"net"

	"github.com/wals5/scaletozero/internal/vm/guest"
)

const (
	MaxCPUs      = 64
	MinMemoryMiB = 256
	MaxMemoryMiB = 1 << 20

	QMP      = "qmp"
	Ethernet = "net"
	Send     = "send"
	Receive  = "receive"
)

type Spec struct {
	ID        string
	UID       string
	MAC       string
	CPUs      int
	MemoryMiB int64
	Incoming  bool
	Guest     guest.Config
}

// Host chooses the executable, kernel and initramfs. The controller supplies
// only a guest specification.
type Host interface {
	Launch(context.Context, Spec) (Machine, error)
}

// Machine owns the process and its channel sockets. Close releases them all.
type Machine interface {
	Dial(ctx context.Context, channel string) (net.Conn, error)
	URI(channel string) string
	Close() error
}

type Local struct {
	QEMU, Kernel, Initrd, Accel string
}
