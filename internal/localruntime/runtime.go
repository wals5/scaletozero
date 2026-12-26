// Package localruntime runs one compute_ctl process per worker on the local host.
package localruntime

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"net/netip"
	"os"
	"os/exec"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/wals5/scaletozero/internal/protocol"
	"github.com/wals5/scaletozero/internal/runtime"
)

type Runtime struct {
	binary, token string
	args          []string

	mu      sync.Mutex
	closed  bool
	workers map[string]*process
}

type process struct {
	instance          runtime.Instance
	cmd               *exec.Cmd
	parent            io.WriteCloser
	ready, done       chan struct{}
	startErr, exitErr error
}

var _ runtime.Runtime = (*Runtime)(nil)

func New(binary string, args []string, token string) (*Runtime, error) {
	path, err := exec.LookPath(binary)
	if err != nil {
		return nil, err
	}
	if token == "" {
		return nil, errors.New("worker token required")
	}
	return &Runtime{binary: path, args: slices.Clone(args), token: token, workers: make(map[string]*process)}, nil
}

func (r *Runtime) List(ctx context.Context) ([]runtime.Instance, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	result := make([]runtime.Instance, 0, len(r.workers))
	for _, p := range r.workers {
		result = append(result, p.instance)
	}
	return result, nil
}

// ExitError provides a confirmed local exit status until the UID is reaped.
// Engine output continues to go directly to stderr.
func (r *Runtime) ExitError(instance runtime.Instance) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	p := r.workers[instance.ID]
	if p == nil || p.instance.UID != instance.UID || !p.instance.Exited {
		return nil
	}
	return p.exitErr
}

// Retrying a canceled Create joins the existing launch. The worker stays
// discoverable by List even while its management address is still unknown.
func (r *Runtime) Create(ctx context.Context, id string) (runtime.Instance, error) {
	p, err := r.ensure(ctx, id)
	if err != nil {
		return runtime.Instance{}, err
	}
	select {
	case <-ctx.Done():
		return runtime.Instance{}, ctx.Err()
	case <-p.ready:
		r.mu.Lock()
		defer r.mu.Unlock()
		if p.startErr != nil {
			return runtime.Instance{}, p.startErr
		}
		return p.instance, nil
	}
}

func (r *Runtime) ensure(ctx context.Context, id string) (*process, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if r.closed {
		return nil, errors.New("local runtime closed")
	}
	if !protocol.ValidID(id) {
		return nil, errors.New("invalid worker ID")
	}
	if p := r.workers[id]; p != nil {
		return p, nil
	}

	cmd := exec.Command(r.binary, append([]string{"--id=" + id, "--watch-parent"}, r.args...)...)
	cmd.Stderr = os.Stderr
	for _, e := range os.Environ() {
		if !strings.HasPrefix(e, "STZ_API_TOKEN=") && !strings.HasPrefix(e, protocol.TokenEnv+"=") {
			cmd.Env = append(cmd.Env, e)
		}
	}
	cmd.Env = append(cmd.Env, protocol.TokenEnv+"="+r.token)
	// When the controller disappears, EOF on this pipe initiates a graceful
	// stop even on SIGKILL. It also avoids Linux's thread-scoped Pdeathsig.
	parent, err := cmd.StdinPipe()
	if err != nil {
		return nil, err
	}
	out, err := cmd.StdoutPipe()
	if err != nil {
		parent.Close()
		return nil, err
	}
	if err := cmd.Start(); err != nil {
		return nil, err
	}
	p := &process{instance: runtime.Instance{ID: id, UID: protocol.NewID()}, cmd: cmd, parent: parent, ready: make(chan struct{}), done: make(chan struct{})}
	r.workers[id] = p
	go r.monitor(p, out)
	return p, nil
}

func readAddress(out io.Reader) (string, error) {
	line, err := bufio.NewReader(out).ReadSlice('\n')
	if err != nil {
		return "", fmt.Errorf("read worker address: %w", err)
	}
	s := string(line[:len(line)-1])
	host, ok := strings.CutPrefix(s, "http://")
	addr, err := netip.ParseAddrPort(host)
	if !ok || err != nil || !addr.Addr().IsLoopback() || addr.Port() == 0 || addr.String() != host {
		return "", errors.New("invalid worker loopback address")
	}
	return s, nil
}

func (r *Runtime) monitor(p *process, out io.ReadCloser) {
	deadline := time.AfterFunc(5*time.Second, func() { _ = out.Close() })
	address, err := readAddress(out)
	deadline.Stop()
	out.Close()
	r.mu.Lock()
	p.instance.URL = address
	if err != nil {
		p.instance.Deleting = true
		_ = p.cmd.Process.Kill()
	} else {
		close(p.ready)
	}
	r.mu.Unlock()

	exitErr := p.cmd.Wait()
	r.mu.Lock()
	defer r.mu.Unlock()
	p.exitErr = exitErr
	if err != nil {
		p.startErr = fmt.Errorf("compute_ctl startup failed (%s): %w; check worker stderr", p.cmd.ProcessState, err)
		close(p.ready)
	}
	p.instance.Exited = true
	if p.instance.Deleting {
		delete(r.workers, p.instance.ID)
	}
	close(p.done)
}

func (r *Runtime) Delete(ctx context.Context, instance runtime.Instance) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	p := r.workers[instance.ID]
	if p == nil {
		return nil
	}
	if p.instance.UID != instance.UID {
		return errors.New("worker UID changed")
	}
	r.stop(p)
	return nil
}

func (r *Runtime) stop(p *process) {
	if p.instance.Exited {
		delete(r.workers, p.instance.ID)
		return
	}
	if !p.instance.Deleting {
		p.instance.Deleting = true
		_ = p.parent.Close()
	}
}

func (r *Runtime) Close() error {
	r.mu.Lock()
	r.closed = true
	var pending []*process
	for _, p := range r.workers {
		r.stop(p)
		if !p.instance.Exited {
			pending = append(pending, p)
		}
	}
	r.mu.Unlock()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	var failures []error
	for _, p := range pending {
		select {
		case <-p.done:
		case <-ctx.Done():
			_ = p.cmd.Process.Kill()
			<-p.done
		}
		if p.exitErr != nil {
			failures = append(failures, fmt.Errorf("worker %s: %w", p.instance.ID, p.exitErr))
		}
	}
	return errors.Join(failures...)
}
