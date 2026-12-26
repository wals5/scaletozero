package supervisor

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/netip"
	"os"
	"os/exec"
	"runtime"
	"strings"
	"syscall"
	"time"

	"github.com/wals5/scaletozero/internal/protocol"
	"golang.org/x/sys/unix"
)

type Config struct {
	Template                                   bool
	CommandAdapter, Service                    bool
	Probe                                      string
	ProbeExec                                  []string
	ID, Token, Listen, EngineAddr              string
	ReadyPath, WorkPath, DrainPath             string
	Slots                                      int
	ProbeTimeout, WorkTimeout, ShutdownTimeout time.Duration
}

func (cfg Config) validate() error {
	if cfg.ID == "" || cfg.Token == "" || strings.ContainsAny(cfg.ID+cfg.Token, " \t\n\r") {
		return errors.New("provide a worker ID and STZ_WORKER_TOKEN without whitespace")
	}
	if cfg.Slots < 1 || cfg.ProbeTimeout <= 0 || cfg.WorkTimeout <= 0 || cfg.ShutdownTimeout <= 0 {
		return errors.New("slots and timeouts must be positive")
	}
	addr, err := netip.ParseAddrPort(cfg.EngineAddr)
	if err != nil || !addr.Addr().IsLoopback() {
		return errors.New("engine-addr must be a loopback IP:port")
	}
	if cfg.Service {
		if cfg.CommandAdapter || cfg.DrainPath != "" || cfg.WorkPath != "/work" {
			return errors.New("service mode cannot use task or drain hooks")
		}
		if cfg.Probe == "" {
			cfg.Probe = "http"
		}
		if err := protocol.ValidateProbe(cfg.Probe, cfg.ProbeExec); err != nil {
			return err
		}
	} else if cfg.Probe != "" || cfg.ProbeExec != nil {
		return errors.New("readiness probes require --adapter=service")
	}
	return protocol.ValidatePaths(cfg.ReadyPath, cfg.WorkPath, cfg.DrainPath)
}

func (cfg Config) engineEnv() []string {
	var env []string
	for _, e := range os.Environ() {
		if !strings.HasPrefix(e, "STZ_API_TOKEN=") && !strings.HasPrefix(e, protocol.TokenEnv+"=") && !strings.HasPrefix(e, "STZ_ENGINE_ADDR=") {
			env = append(env, e)
		}
	}
	env = append(env, "STZ_ENGINE_ADDR="+cfg.EngineAddr)
	return env
}

// Run owns one engine process group and waits until the direct child is reaped.
// The only output on stdout is the management URL, even if the child logs.
func Run(cfg Config, argv []string, stdout io.Writer, signals <-chan os.Signal) error {
	if len(argv) == 0 {
		return errors.New("provide an engine command after --")
	}
	if err := cfg.validate(); err != nil {
		return err
	}
	ln, err := net.Listen("tcp", cfg.Listen)
	if err != nil {
		return err
	}
	defer ln.Close()
	// An engine taking an address instead of a socket must bind it on startup.
	engine, err := net.Listen("tcp", cfg.EngineAddr)
	if err != nil {
		return err
	}
	cfg.EngineAddr = engine.Addr().String()
	if cfg.Service {
		// Long-lived services can spawn child processes (e.g. a JVM).
		// Adopt them even when compute_ctl is not PID 1.
		if err := unix.Prctl(unix.PR_SET_CHILD_SUBREAPER, 1, 0, 0, 0); err != nil {
			engine.Close()
			return err
		}
		argv = expand(argv, cfg.EngineAddr)
		cfg.ProbeExec = expand(cfg.ProbeExec, cfg.EngineAddr)
	}
	cmd := exec.Command(argv[0], argv[1:]...)
	cmd.Stdout, cmd.Stderr = os.Stderr, os.Stderr
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true, Pdeathsig: syscall.SIGKILL}
	if cfg.CommandAdapter {
		// The adapter owns a separate process group per in-flight command.
		// Even on an abrupt supervisor exit it must cancel those groups.
		cmd.SysProcAttr.Pdeathsig = syscall.SIGTERM
	}
	cmd.Env = cfg.engineEnv()
	if err := engine.Close(); err != nil {
		return err
	}
	// Pdeathsig follows the creating OS thread on Linux.
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	if err := cmd.Start(); err != nil {
		return err
	}

	var exitErr error
	done := make(chan struct{})
	go func() { exitErr = cmd.Wait(); close(done) }()
	pgid := -cmd.Process.Pid
	defer func() {
		// Also clear descendants left behind by an independently exiting engine.
		_ = syscall.Kill(pgid, syscall.SIGKILL)
		<-done
		if os.Getpid() == 1 || cfg.Service {
			for {
				if _, err := syscall.Wait4(pgid, nil, 0, nil); err != nil && err != syscall.EINTR {
					break
				}
			}
		}
	}()

	w := newWorker(cfg)
	defer w.engine.CloseIdleConnections()
	srv := &http.Server{Handler: w, ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 15 * time.Second, IdleTimeout: time.Minute, MaxHeaderBytes: 16 << 10}
	serverErr := make(chan error, 1)
	go func() { serverErr <- srv.Serve(ln) }()
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		if srv.Shutdown(ctx) != nil {
			_ = srv.Close()
		}
	}()
	if cfg.CommandAdapter {
		// A failed drain still needs bounded cleanup before the engine group
		// is killed. SIGTERM cancels the adapter's active task contexts.
		defer func() {
			if cmd.Process.Signal(syscall.SIGTERM) == nil {
				select {
				case <-done:
				case <-time.After(3 * time.Second):
				}
			}
		}()
	}
	if _, err := fmt.Fprintln(stdout, "http://"+ln.Addr().String()); err != nil {
		return err
	}

	sig := syscall.SIGTERM
	approved := false
	select {
	case <-done:
		return exitErr
	case err := <-serverErr:
		return err
	case <-w.stop:
		approved = true
	case s := <-signals:
		sig = s.(syscall.Signal)
	}

	// An external stop shares a single grace period between drain and exit.
	// Never treat a timeout and subsequent group kill as successful shutdown.
	ctx, cancel := context.WithTimeout(context.Background(), cfg.ShutdownTimeout)
	defer cancel()
	for !approved && !w.drain(ctx, false) {
		select {
		case <-w.stop:
			approved = true
		case <-done:
			return exitErr
		case <-ctx.Done():
			return fmt.Errorf("drain: %w", ctx.Err())
		case <-time.After(50 * time.Millisecond):
		}
	}
	if err := syscall.Kill(pgid, sig); err != nil && err != syscall.ESRCH {
		return err
	}
	select {
	case <-done:
		if cfg.Service {
			// The leader (for example a Python launcher) may exit before
			// its children finish graceful shutdown. Share the same deadline.
			if err := waitGroup(ctx, pgid); err != nil {
				return fmt.Errorf("engine child shutdown: %w", err)
			}
		}
		if ws, ok := cmd.ProcessState.Sys().(syscall.WaitStatus); ok && ws.Signaled() && ws.Signal() == sig {
			return nil
		}
		return exitErr
	case <-ctx.Done():
		return fmt.Errorf("engine shutdown: %w", ctx.Err())
	}
}

func waitGroup(ctx context.Context, pgid int) error {
	for {
		pid, err := syscall.Wait4(pgid, nil, syscall.WNOHANG, nil)
		switch {
		case err == syscall.ECHILD:
			return nil
		case err == syscall.EINTR || pid > 0:
			continue
		case err != nil:
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(10 * time.Millisecond):
		}
	}
}
