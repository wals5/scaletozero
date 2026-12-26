package supervisor

import (
	"context"
	"crypto/subtle"
	"net"
	"net/http"
	"os/exec"
	"strings"
	"syscall"

	"github.com/wals5/scaletozero/internal/protocol"
	"github.com/wals5/scaletozero/internal/proxy/relay"
)

// Expand only the two documented placeholders, without a shell. The same
// address is passed to the engine and its readiness probe.
func expand(args []string, addr string) []string {
	host, port, _ := net.SplitHostPort(addr)
	replace := strings.NewReplacer("{host}", host, "{port}", port)
	values := make([]string, len(args))
	for i, arg := range args {
		values[i] = replace.Replace(arg)
	}
	return values
}

func (w *worker) probe(ctx context.Context) bool {
	ctx, cancel := context.WithTimeout(ctx, w.cfg.ProbeTimeout)
	defer cancel()
	switch w.cfg.Probe {
	case "tcp", "exec":
		// Exec may add application checks. A successful command before the
		// child starts listening must not release a waiting first request.
		conn, err := (&net.Dialer{}).DialContext(ctx, "tcp", w.cfg.EngineAddr)
		if err != nil {
			return false
		}
		conn.Close()
		if w.cfg.Probe == "tcp" {
			return true
		}
		args := w.cfg.ProbeExec
		cmd := exec.CommandContext(ctx, args[0], args[1:]...)
		cmd.Env = w.cfg.engineEnv()
		cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
		cmd.Cancel = func() error { return syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL) }
		err = cmd.Run()
		// compute_ctl adopts orphaned children. A probe must leave no
		// background work behind, including on timeout.
		if cmd.Process != nil {
			pgid := -cmd.Process.Pid
			_ = syscall.Kill(pgid, syscall.SIGKILL)
			if waitGroup(context.Background(), pgid) != nil {
				return false
			}
		}
		return err == nil
	default:
		code, _, err := w.call(ctx, "GET", w.cfg.ReadyPath, nil)
		return err == nil && code == http.StatusOK
	}
}

// A service request is routed before management dispatch, so the application's
// own /status, /drain, /work, etc. cannot invoke control operations.
func (w *worker) service(rw http.ResponseWriter, r *http.Request) {
	if !w.cfg.Service || len(r.Header.Values(protocol.ServiceHeader)) != 1 ||
		subtle.ConstantTimeCompare([]byte(r.Header.Get(protocol.ServiceHeader)), []byte(w.cfg.Token)) != 1 {
		http.Error(rw, "invalid service endpoint", http.StatusForbidden)
		return
	}
	w.mu.Lock()
	matches := !w.unbound() && len(r.Header.Values(protocol.WorkerIDHeader)) == 1 && r.Header.Get(protocol.WorkerIDHeader) == w.id
	w.mu.Unlock()
	if !matches {
		http.Error(rw, "worker identity mismatch", http.StatusConflict)
		return
	}
	if !relay.Supported(rw, r) || !w.admit(rw, r) {
		return
	}
	completed := false
	defer func() { w.complete(!completed) }()

	// After admission, account for engine execution even if the proxy loses
	// its client. Service mode requires synchronous, request-scoped engines.
	ctx := context.WithoutCancel(r.Context())
	completed = relay.Forward(discardOnDisconnect{rw}, r.WithContext(ctx), w.cfg.EngineAddr, "", "", w.cfg.WorkTimeout)
}

// Keep draining an accepted engine response to EOF after a downstream
// disconnect. Otherwise the worker could look idle during a long query.
type discardOnDisconnect struct{ http.ResponseWriter }

func (d discardOnDisconnect) Unwrap() http.ResponseWriter { return d.ResponseWriter }
func (d discardOnDisconnect) Write(p []byte) (int, error) {
	_, _ = d.ResponseWriter.Write(p)
	return len(p), nil
}
