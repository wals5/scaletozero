package vmruntime

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"time"

	"github.com/wals5/scaletozero/internal/protocol"
	"github.com/wals5/scaletozero/internal/scaling/pressure"
	"github.com/wals5/scaletozero/internal/vm/node"
	"github.com/wals5/scaletozero/internal/vm/qmp"
)

// MigrationTiming describes the last completed move. QEMU's downtime is
// measured on the source within the transfer phase. A client can also see
// delay while the gateway switches and the destination resumes.
type MigrationTiming struct {
	SwitchedAt    time.Time `json:"switched_at"`
	VerifyUS      int64     `json:"verify_us"`   // within TransferUS
	ContinueUS    int64     `json:"continue_us"` // within ResumeUS
	DirtySyncs    int64     `json:"dirty_syncs,omitempty"`
	PrepareUS     int64     `json:"prepare_us"`
	TransferUS    int64     `json:"transfer_us"`
	SwitchUS      int64     `json:"switch_us"`
	ResumeUS      int64     `json:"resume_us"`
	CleanupUS     int64     `json:"cleanup_us"`
	TotalUS       int64     `json:"total_us"`
	QMPDowntimeMS *int64    `json:"qmp_downtime_ms,omitempty"`
}

// Migrate keeps the source authoritative through pre-copy. The destination
// starts with -S, so there is no window with two guest TCP stacks sending.
func (r *Runtime) Migrate(ctx context.Context, id, uid, target string) error {
	return r.migrate(ctx, move{id: id, uid: uid, to: target})
}

func (r *Runtime) migrate(ctx context.Context, plan move) error {
	start := time.Now()
	m, err := r.begin(ctx, plan.id, plan.uid, "migrate")
	if err != nil {
		return err
	}
	defer r.end(m)
	automatic := plan.from != ""
	if automatic {
		r.mu.Lock()
		active := m.canAutoMove() && m.host == plan.from
		r.mu.Unlock()
		if !active {
			return ErrConflict
		}
	}
	target := plan.to
	host := r.config.Hosts[target]
	if host == nil || m.host == target {
		return ErrTarget
	}
	ctx, cancel := context.WithTimeout(ctx, 3*time.Minute)
	defer cancel()
	s, err := r.worker.Status(ctx, m.instance)
	if err != nil {
		return err
	}
	if s.Phase != protocol.Ready || s.Active == nil {
		return ErrConflict
	}
	// Check the actual source accelerator before reserving either worker.
	old := m.running
	src := monitor(old)
	if err := src.CheckLiveMigration(ctx); err != nil {
		if errors.Is(err, qmp.ErrLiveMigrationUnsupported) {
			return fmt.Errorf("%w: %w", ErrConflict, err)
		}
		return fmt.Errorf("check migration source: %w", err)
	}
	// The operation lock now excludes resizing. Recheck the actual balloon
	// before reserving the worker or launching a destination.
	if automatic {
		actual, err := src.Memory(ctx)
		if err != nil {
			return fmt.Errorf("verify migration RAM: %w", err)
		}
		if *s.Active == 0 || actual != m.spec.MemoryMiB*mib {
			return ErrConflict
		}
	} else if m.auto != nil && m.reduced && *s.Active > 0 {
		sample, err := readPressure(ctx, m, src, s)
		if err != nil || !canMoveReduced(*r.config.Pressure, sample) {
			return fmt.Errorf("%w: cannot verify memory reserve for migration; restore full RAM first", ErrConflict)
		}
	}
	release, err := r.reserve(ctx, m, false)
	if err != nil {
		return err
	}
	defer release()
	spec := m.spec
	spec.Incoming = true
	dest, port, err := launch(ctx, host, spec, m.gw)
	if err != nil {
		return fmt.Errorf("prepare destination: %w", err)
	}
	dst, closeDst := monitor(dest).Session()
	defer closeDst()
	r.changing(m)
	timing := MigrationTiming{PrepareUS: time.Since(start).Microseconds()}
	err = copyState(ctx, old, dest, src, dst, &timing)
	transferred := time.Since(start).Microseconds()
	timing.TransferUS = transferred - timing.PrepareUS
	if err == nil {
		err = ctx.Err()
	}
	if err == nil {
		err = port.Commit()
	}
	if err != nil {
		port.Abort()
		// Dispose of the fenced target before allowing the source to run.
		err = errors.Join(err, dest.Close())
		recovery, stop := context.WithTimeout(context.Background(), 10*time.Second)
		defer stop()
		if resumeErr := recoverSource(recovery, src); resumeErr != nil {
			err = errors.Join(err, resumeErr)
			// A running guest can outlive a broken monitor. Only retire it
			// when neither QMP nor the supervisor can confirm liveness.
			if _, probeErr := r.worker.Status(context.Background(), m.instance); probeErr != nil {
				err = errors.Join(err, probeErr, old.Close())
			}
		}
		return err
	}
	// The NIC has moved. Never resume the source after this point, even
	// when the caller disconnects before receiving the response.
	timing.SwitchedAt = time.Now()
	switched := timing.SwitchedAt.Sub(start).Microseconds()
	timing.SwitchUS = switched - transferred
	r.mu.Lock()
	m.host, m.running = target, dest
	r.mu.Unlock()
	resume, stop := context.WithTimeout(context.Background(), 15*time.Second)
	defer stop()
	err = dst.Cont(resume)
	timing.ContinueUS = time.Since(start).Microseconds() - switched
	if err == nil {
		err = waitState(resume, dst, "running")
	}
	if err != nil && resume.Err() == nil {
		// cont may have succeeded even if its reply or the next status
		// query was lost. Verify on a fresh tunnel without replaying cont.
		closeDst()
		if state, probeErr := monitor(dest).Status(resume); probeErr == nil && state == "running" {
			err = nil
		} else {
			err = errors.Join(err, probeErr)
		}
	}
	if err != nil {
		// Avoid retaining a permanently paused worker. A lost link marks the
		// instance terminal and the job store can retry the uncommitted work.
		return errors.Join(fmt.Errorf("resume destination: %w", err), dest.Close(), old.Close())
	}
	resumed := time.Since(start).Microseconds()
	if err := old.Close(); err != nil {
		return err
	}
	timing.ResumeUS = resumed - switched
	timing.TotalUS = time.Since(start).Microseconds()
	timing.CleanupUS = timing.TotalUS - resumed
	r.mu.Lock()
	m.lastMigration = &timing
	r.mu.Unlock()
	return nil
}

// A manual move may preserve a reduced guest if it still meets the
// same reserve required to run at that size. CPU-only changes need no RAM.
func canMoveReduced(p pressure.Policy, s pressure.Sample) bool {
	return s.Valid(p.Max) && s.MemoryMiB >= p.Min.MemoryMiB &&
		(s.MemoryMiB == p.Max.MemoryMiB || pressure.HasReserve(s, s.MemoryMiB))
}

func copyState(ctx context.Context, old, dest node.Machine, source, dst *qmp.Client, timing *MigrationTiming) error {
	if err := dst.Incoming(ctx, dest.URI(node.Receive)); err != nil {
		return fmt.Errorf("enable incoming: %w", err)
	}
	receiver, err := dest.Dial(ctx, node.Receive)
	if err != nil {
		return fmt.Errorf("connect receiver: %w", err)
	}
	defer receiver.Close()
	sender, err := old.Dial(ctx, node.Send)
	if err != nil {
		return fmt.Errorf("open sender: %w", err)
	}
	defer sender.Close()
	src, closeSrc := source.Session()
	defer closeSrc()
	sent, stop := bridge(sender, receiver)
	defer stop()
	// Keep the source running through more dirty-page rounds. This
	// target applies only to live moves, never to frozen template capture.
	if err := src.SetDowntime(ctx, 50*time.Millisecond); err != nil {
		return fmt.Errorf("set migration downtime: %w", err)
	}
	if err := src.Migrate(ctx, old.URI(node.Send)); err != nil {
		return fmt.Errorf("start migration: %w", err)
	}
	// Wake the last poll as soon as the state stream ends. The stream
	// can also close on error, so QMP must still confirm both guests.
	if err := pollOn(ctx, sent, pollInterval, func() (bool, error) {
		info, err := src.QueryMigration(ctx)
		if info.Status == "cancelled" {
			return false, errors.New("migration cancelled")
		}
		timing.QMPDowntimeMS, timing.DirtySyncs = info.DowntimeMS, info.RAM.DirtySyncs
		return info.Status == "completed", err
	}); err != nil {
		return fmt.Errorf("pre-copy: %w", err)
	}
	verify := time.Now()
	if err := waitState(ctx, src, "postmigrate"); err != nil {
		return err
	}
	closeSrc()
	if err := waitState(ctx, dst, "paused"); err != nil {
		return err
	}
	timing.VerifyUS = time.Since(verify).Microseconds()
	return nil
}

// Relay only the lifetime of this migration. Both node connections are
// authenticated separately and QEMU's migration sockets stay host-private.
func bridge(sender, receiver net.Conn) (<-chan struct{}, func()) {
	sent, back := make(chan struct{}), make(chan struct{})
	pump := func(dst, src net.Conn, done chan struct{}) {
		defer close(done)
		_, err := io.Copy(dst, src)
		if err != nil {
			// Propagate a broken tunnel immediately. Waiting for a full
			// migration timeout would leave the source blocked on writes.
			_ = src.Close()
			_ = dst.Close()
		} else if half, ok := dst.(interface{ CloseWrite() error }); ok {
			_ = half.CloseWrite()
		}
	}
	go pump(receiver, sender, sent)
	go pump(sender, receiver, back)
	return sent, func() { sender.Close(); receiver.Close(); <-sent; <-back }
}

func waitState(ctx context.Context, c *qmp.Client, want string) error {
	var last string
	err := pollOn(ctx, nil, time.Millisecond, func() (bool, error) {
		status, err := c.Status(ctx)
		last = status
		return status == want, err
	})
	if err != nil {
		return fmt.Errorf("waiting for %s (last %q): %w", want, last, err)
	}
	return nil
}

type recoveryMonitor interface {
	Cancel(context.Context) error
	Migration(context.Context) (string, error)
	Status(context.Context) (string, error)
	Cont(context.Context) error
}

// Before NIC commit the source is authoritative. The caller has already
// disposed of the target, so retry lost monitor replies until running is
// confirmed. Bound individual probes so one stall cannot consume recovery.
func recoverSource(ctx context.Context, c recoveryMonitor) error {
	var last error
	err := poll(ctx, func() (bool, error) {
		probe, stop := context.WithTimeout(ctx, time.Second)
		defer stop()
		progress, queryErr := c.Migration(probe)
		if queryErr != nil && progress != "failed" {
			last = queryErr
			return false, nil
		}
		switch progress {
		case "none", "failed", "cancelled", "completed":
		default:
			last = c.Cancel(probe)
			return false, nil
		}
		state, err := c.Status(probe)
		if err != nil {
			last = err
			return false, nil
		}
		switch state {
		case "running":
			return true, nil
		case "postmigrate", "paused":
			last = c.Cont(probe)
		default:
			last = fmt.Errorf("unexpected source state %q", state)
		}
		return false, nil
	})
	if err != nil {
		return fmt.Errorf("source recovery: %w", errors.Join(err, last))
	}
	return nil
}

const pollInterval = 50 * time.Millisecond

func poll(ctx context.Context, fn func() (bool, error)) error {
	return pollOn(ctx, nil, pollInterval, fn)
}

func pollOn(ctx context.Context, wake <-chan struct{}, delay time.Duration, fn func() (bool, error)) error {
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		if ok, err := fn(); err != nil || ok {
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-wake:
			wake = nil // consume EOF only once, even if QEMU is still busy
			// Once the relay drains, a nearly complete QMP transition
			// should not cost another full pre-copy polling interval.
			delay = time.Millisecond
		case <-time.After(delay):
			delay = min(2*delay, pollInterval)
		}
	}
}
