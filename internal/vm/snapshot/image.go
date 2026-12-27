// Package snapshot holds one unassigned VM template for a controller lifetime.
// A file-backed migration stream keeps the template independent of the worker
// process, the VM host and the engine's object storage.
package snapshot

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"time"

	"github.com/wals5/scaletozero/internal/vm/node"
	"github.com/wals5/scaletozero/internal/vm/qmp"
)

// An image has a single writer. After Capture succeeds, any number of readers
// may restore concurrently using independent offsets. The owner joins them
// before Close.
type Image struct {
	file *os.File
	size int64
}

func New(dir string) (*Image, error) {
	f, err := os.CreateTemp(dir, "stz-template-*")
	if err != nil {
		return nil, fmt.Errorf("create VM snapshot: %w", err)
	}
	// Linux retains the contents as long as the controller has the open
	// descriptor. Even an abrupt exit cannot leave a stale template behind.
	if err := os.Remove(f.Name()); err != nil {
		f.Close()
		return nil, err
	}
	return &Image{file: f}, nil
}

func (i *Image) Close() error { return i.file.Close() }
func (i *Image) Bytes() int64 { return i.size }

// Capture freezes an unassigned guest. Only resume the original after the
// entire stream has reached disk and QEMU confirms a completed migration.
// The caller discards the machine if any stage fails.
func (i *Image) Capture(ctx context.Context, vm node.Machine, c *qmp.Client) error {
	if i.size != 0 {
		return errors.New("VM template already captured")
	}
	if err := c.Stop(ctx); err != nil {
		return err
	}
	if err := wait(ctx, c, "paused"); err != nil {
		return err
	}
	stream, err := vm.Dial(ctx, node.Send)
	if err != nil {
		return err
	}
	defer stream.Close()
	stop := context.AfterFunc(ctx, func() { stream.Close() })
	defer stop()
	if err := c.Migrate(ctx, vm.URI(node.Send)); err != nil {
		return err
	}
	n, err := io.Copy(i.file, stream)
	if err != nil {
		return fmt.Errorf("save VM state: %w", err)
	}
	if n == 0 {
		return errors.New("empty VM snapshot")
	}
	if err := wait(ctx, c, "postmigrate"); err != nil {
		return err
	}
	if err := resume(ctx, c); err != nil {
		return err
	}
	i.size = n
	return nil
}

// RestoreTiming uses the controller's monotonic clock. Incoming includes
// QEMU's initial handshake. Load ends at a confirmed, paused destination.
type RestoreTiming struct {
	IncomingUS int64 `json:"incoming_us"`
	LoadUS     int64 `json:"load_us"`
	ResumeUS   int64 `json:"resume_us"`
	TotalUS    int64 `json:"total_us"`
}

func (i *Image) Restore(ctx context.Context, vm node.Machine, c *qmp.Client) (*RestoreTiming, error) {
	if i.size == 0 {
		return nil, errors.New("no completed VM snapshot")
	}
	start := time.Now()
	if err := c.Incoming(ctx, vm.URI(node.Receive)); err != nil {
		return nil, err
	}
	stream, err := vm.Dial(ctx, node.Receive)
	if err != nil {
		return nil, err
	}
	defer stream.Close()
	connected := time.Now()
	if err := i.send(ctx, stream); err != nil {
		return nil, err
	}
	if err := wait(ctx, c, "paused"); err != nil {
		return nil, err
	}
	loaded := time.Now()
	if err := resume(ctx, c); err != nil {
		return nil, err
	}
	total := time.Since(start).Microseconds()
	incoming := connected.Sub(start).Microseconds()
	paused := loaded.Sub(start).Microseconds()
	return &RestoreTiming{
		IncomingUS: incoming, LoadUS: paused - incoming,
		ResumeUS: total - paused, TotalUS: total,
	}, nil
}

func (i *Image) send(ctx context.Context, stream net.Conn) error {
	stop := context.AfterFunc(ctx, func() { stream.Close() })
	defer stop()
	// Local QEMU can use sendfile. Reopen the anonymous file for a private
	// offset per clone (dup would share it). Keep the bounded reader for
	// tunnels and hosts without procfs. Never retry a partially sent stream.
	var src io.Reader = io.NewSectionReader(i.file, 0, i.size)
	if _, local := stream.(*net.UnixConn); local {
		if f, err := os.Open(fmt.Sprintf("/proc/self/fd/%d", i.file.Fd())); err == nil {
			defer f.Close()
			src = f
		}
	}
	n, err := io.Copy(stream, src)
	if err != nil {
		return fmt.Errorf("restore VM state: %w", err)
	}
	if n != i.size {
		return io.ErrUnexpectedEOF
	}
	return nil
}

func resume(ctx context.Context, c *qmp.Client) error {
	if err := c.Cont(ctx); err != nil {
		return err
	}
	return wait(ctx, c, "running")
}

func wait(ctx context.Context, c *qmp.Client, want string) error {
	for {
		got, err := c.Status(ctx)
		if err != nil {
			return err
		}
		if got == want {
			return nil
		}
		if want != "running" {
			progress, err := c.Migration(ctx)
			if err != nil {
				return err
			}
			if progress == "cancelled" {
				return errors.New("VM snapshot cancelled")
			}
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("VM state %s, wanted %s: %w", got, want, ctx.Err())
		case <-time.After(10 * time.Millisecond):
		}
	}
}
