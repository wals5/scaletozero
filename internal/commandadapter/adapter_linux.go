// Package commandadapter presents a foreground stdin/stdout command as a
// synchronous HTTP engine managed by compute_ctl.
package commandadapter

import (
	"context"
	"errors"
	"net"
	"net/http"
	"net/netip"
	"os/exec"
	"time"

	"github.com/wals5/scaletozero/internal/storage"
	"github.com/wals5/scaletozero/internal/storage/objecttask"
	"golang.org/x/sys/unix"
)

// Run executes in a dedicated child of compute_ctl.
func Run(ctx context.Context, addr, root string, argv []string, timeout time.Duration) error {
	ap, err := netip.ParseAddrPort(addr)
	if err != nil || !ap.Addr().IsLoopback() || ap.Port() == 0 {
		return errors.New("STZ_ENGINE_ADDR must be a loopback IP:port")
	}
	if len(argv) == 0 || timeout <= 0 {
		return errors.New("command and positive work timeout required")
	}
	if _, err := exec.LookPath(argv[0]); err != nil {
		return err
	}
	store, err := storage.Open(root)
	if err != nil {
		return err
	}
	defer store.Close()
	if err := unix.Prctl(unix.PR_SET_CHILD_SUBREAPER, 1, 0, 0, 0); err != nil {
		return err
	}
	cmd := command{argv: argv, limit: storage.MaxObjectSize}
	server := &http.Server{
		Addr: addr, Handler: objecttask.New(store, timeout, cmd.process),
		BaseContext: func(net.Listener) context.Context { return ctx },
		ReadTimeout: 5 * time.Second, IdleTimeout: time.Minute,
	}
	done := make(chan error, 1)
	go func() { done <- server.ListenAndServe() }()
	select {
	case err := <-done:
		return err
	case <-ctx.Done():
		shutdown, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		return server.Shutdown(shutdown)
	}
}
