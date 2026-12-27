// Package vmruntime implements a managed pool of diskless VMs. Worker
// identity and the network gateway outlive the QEMU process on either host.
package vmruntime

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"sort"
	"sync"
	"time"

	"github.com/wals5/scaletozero/internal/protocol"
	"github.com/wals5/scaletozero/internal/runtime"
	"github.com/wals5/scaletozero/internal/scaling/pressure"
	"github.com/wals5/scaletozero/internal/vm/guest"
	"github.com/wals5/scaletozero/internal/vm/network"
	"github.com/wals5/scaletozero/internal/vm/node"
	"github.com/wals5/scaletozero/internal/vm/qmp"
	"github.com/wals5/scaletozero/internal/vm/snapshot"
	"github.com/wals5/scaletozero/internal/workerclient"
)

var (
	ErrMissing  = errors.New("VM not found")
	ErrConflict = errors.New("VM identity, host or lifecycle conflict")
	ErrTarget   = errors.New("invalid VM target")
)

type Config struct {
	Hosts          map[string]node.Host
	Initial        string
	Fallbacks      []string
	Placement      string // ordered (default), capacity, or balance
	QEMU           string
	Token          string
	Args, Env      []string
	Ports          []int
	CPUs           int
	MemoryMiB      int64
	SnapshotDir    string           // optional scratch directory for one unassigned worker image
	StartupTimeout time.Duration    // guest startup, including template capture or restore
	IdleSize       Size             // zero disables automatic standby
	Pressure       *pressure.Policy // nil disables active resizing
}

type Runtime struct {
	config      Config
	worker      *workerclient.Client
	lifecycle   sync.Mutex // serialize process creation and reaping outside the inventory lock
	mu          sync.Mutex
	vms         map[string]*machine
	closed      bool
	template    *template
	changes     chan struct{}
	stopBalance func()
}

var _ runtime.Runtime = (*Runtime)(nil)

type machine struct {
	instance        runtime.Instance
	spec            node.Spec
	gw              *network.Gateway
	host            string
	startup         string
	snapshotBytes   int64
	created         time.Time
	timing          StartupTiming
	lastMigration   *MigrationTiming
	cancelBoot      context.CancelFunc
	operation       string
	standby         bool
	reduced         bool
	manualLowRAM    bool // placement only, a manual reduction need not block dispatch
	auto            *autoControl
	retryAt         time.Time
	restoreFailures int
	requests        int // dispatched locally, including calls still on the wire
	dispatchVersion uint64
	// Only the holder of the operation may change the running machine.
	running node.Machine
	done    chan struct{}
}

func New(cfg Config) (*Runtime, error) {
	if cfg.QEMU == "" || cfg.Token == "" || len(cfg.Args) == 0 || cfg.Hosts[cfg.Initial] == nil {
		return nil, errors.New("provide QEMU, a worker token, an initial VM host and engine arguments")
	}
	for name, h := range cfg.Hosts {
		if !protocol.ValidID(name) || h == nil {
			return nil, errors.New("invalid VM host")
		}
	}
	hosts := map[string]bool{cfg.Initial: true}
	for _, name := range cfg.Fallbacks {
		if hosts[name] || cfg.Hosts[name] == nil {
			return nil, fmt.Errorf("duplicate or unknown fallback host %q", name)
		}
		hosts[name] = true
	}
	if err := cfg.validatePlacement(); err != nil {
		return nil, err
	}
	if cfg.StartupTimeout < 0 {
		return nil, errors.New("VM startup timeout must not be negative")
	}
	if cfg.StartupTimeout == 0 {
		cfg.StartupTimeout = 90 * time.Second
	}
	if cfg.CPUs < 1 || cfg.CPUs > node.MaxCPUs || cfg.MemoryMiB < node.MinMemoryMiB || cfg.MemoryMiB > node.MaxMemoryMiB {
		return nil, errors.New("VM ceiling must be 1..64 CPUs, 256..1048576 MiB")
	}
	ceiling := Size{cfg.CPUs, cfg.MemoryMiB}
	if idle := cfg.IdleSize; idle != (Size{}) && (!idle.valid(ceiling) || idle == ceiling) {
		return nil, errors.New("standby size must fit the VM and reduce at least one resource")
	}
	if cfg.Pressure != nil {
		policy := *cfg.Pressure
		policy.Max = pressure.Size(ceiling)
		if err := policy.Validate(); err != nil {
			return nil, err
		}
		cfg.Pressure = &policy
	}
	if len(cfg.Ports) > 0 && (cfg.SnapshotDir != "" || cfg.Pressure != nil || cfg.IdleSize != (Size{})) {
		return nil, errors.New("--vm-ports bypasses activity tracking and cannot be used with snapshots, automatic resizing or standby")
	}
	seen := map[int]bool{network.Control: true, network.Resources: true}
	for _, port := range cfg.Ports {
		if seen[port] || port < 1 || port > 65535 {
			return nil, fmt.Errorf("invalid or reserved VM port %d", port)
		}
		seen[port] = true
	}
	r := &Runtime{changes: make(chan struct{}, 1), config: cfg, worker: workerclient.New(cfg.Token, time.Minute), vms: make(map[string]*machine)}
	if cfg.SnapshotDir != "" {
		image, err := snapshot.New(cfg.SnapshotDir)
		if err != nil {
			return nil, err
		}
		r.template = &template{image: image}
	}
	if cfg.Placement == "balance" {
		r.startBalance()
	}
	return r, nil
}

func monitor(m node.Machine) *qmp.Client {
	return qmp.New(func(ctx context.Context) (net.Conn, error) { return m.Dial(ctx, node.QMP) })
}

func (r *Runtime) Create(parent context.Context, id string) (runtime.Instance, error) {
	r.lifecycle.Lock()
	defer r.lifecycle.Unlock()
	if r.closed {
		return runtime.Instance{}, net.ErrClosed
	}
	if !protocol.ValidID(id) {
		return runtime.Instance{}, ErrTarget
	}
	r.mu.Lock()
	if m := r.vms[id]; m != nil {
		defer r.mu.Unlock()
		return m.current(), nil
	}
	r.mu.Unlock()
	ctx, cancel := context.WithTimeout(parent, 30*time.Second)
	defer cancel()
	cfg := r.config
	started := time.Now()
	gw, err := network.Open(ctx, cfg.QEMU, cfg.Ports)
	if err != nil {
		return runtime.Instance{}, err
	}
	gateway := time.Now()
	uid := protocol.NewID()
	spec := node.Spec{ID: id, UID: uid, CPUs: cfg.CPUs, MemoryMiB: cfg.MemoryMiB,
		MAC:   fmt.Sprintf("02:%s:%s:%s:%s:%s", uid[:2], uid[2:4], uid[4:6], uid[6:8], uid[8:10]),
		Guest: guest.Config{ID: id, Token: cfg.Token, Args: cfg.Args, Env: cfg.Env},
	}
	r.mu.Lock()
	startup := r.template.plan(&spec)
	r.mu.Unlock()
	host, vm, err := cfg.place(ctx, &spec, gw)
	if (startup == buildTemplate || startup == restoreTemplate) && (err != nil || !spec.Guest.Template) {
		r.mu.Lock()
		// An individual host's cold fallback does not invalidate the image.
		if errors.Is(err, errTemplateRejected) {
			r.template.disabled = true
			r.template.failure = err.Error()
			slog.Warn("template placement failed, switching to cold boot", "startup", startup, "error", err)
		} else if startup == buildTemplate {
			r.template.id = ""
		}
		r.template.release()
		r.mu.Unlock()
		startup = coldFallback
	}
	if err != nil {
		gw.Close()
		return runtime.Instance{}, err
	}
	i := runtime.Instance{ID: id, UID: uid, URL: "http://" + gw.Address(network.Control)}
	r.mu.Lock()
	defer r.mu.Unlock()
	m := &machine{instance: i, spec: spec, gw: gw, host: host, running: vm, startup: startup, created: started,
		timing: StartupTiming{GatewayUS: gateway.Sub(started).Microseconds(), LaunchUS: time.Since(gateway).Microseconds()}}
	r.vms[id] = m
	r.prepareLocked(m)
	if cfg.Pressure != nil {
		r.startPressure(m, *cfg.Pressure)
	}
	return m.current(), nil
}

var errTemplateRejected = errors.New("all boot hosts rejected the template specification")

// place tries only explicitly allowed boot hosts. Reserve part of the
// creation deadline for each remaining node so one stalled launch cannot
// consume the whole budget. A successful NIC commit ends placement.
func (cfg Config) place(ctx context.Context, spec *node.Spec, gw *network.Gateway) (string, node.Machine, error) {
	hosts, err := cfg.candidates(ctx)
	if err != nil {
		return "", nil, err
	}
	deadline, _ := ctx.Deadline()
	var failures error
	// Capacity filtering, one unavailable host, or a transport error leaves
	// at least one possible home for the template on the next attempt.
	rejected := spec.Guest.Template && len(hosts) == 1+len(cfg.Fallbacks)
	for index, name := range hosts {
		if err := ctx.Err(); err != nil {
			return "", nil, errors.Join(failures, err)
		}
		attempt, cancel := context.WithTimeout(ctx, time.Until(deadline)/time.Duration(len(hosts)-index))
		candidate := *spec
		vm, port, err := launch(attempt, cfg.Hosts[name], candidate, gw)
		// A mixed pool may have only one reachable host. Try that host
		// cold within its budget, leaving other nodes' template intact.
		if len(cfg.Fallbacks) > 0 && candidate.Guest.Template && errors.Is(err, node.ErrInvalidSpec) && attempt.Err() == nil {
			candidate.Guest.Template, candidate.Incoming = false, false
			candidate.Guest.ID = candidate.ID
			vm, port, err = launch(attempt, cfg.Hosts[name], candidate, gw)
		}
		cancel()
		if err == nil {
			if err = port.Commit(); err == nil {
				*spec = candidate
				return name, vm, nil
			}
			port.Abort()
			err = errors.Join(err, vm.Close())
		}
		rejected = rejected && errors.Is(err, node.ErrInvalidSpec)
		failures = errors.Join(failures, fmt.Errorf("VM host %s: %w", name, err))
		slog.Warn("VM placement failed", "worker", spec.ID, "host", name, "error", err)
	}
	if rejected {
		failures = errors.Join(errTemplateRejected, failures)
	}
	return "", nil, failures
}

func launch(ctx context.Context, host node.Host, spec node.Spec, gw *network.Gateway) (node.Machine, *network.Port, error) {
	vm, err := host.Launch(ctx, spec)
	if err != nil {
		return nil, nil, err
	}
	link, err := vm.Dial(ctx, node.Ethernet)
	if err != nil {
		vm.Close()
		return nil, nil, err
	}
	p, err := gw.Prepare(link)
	if err != nil {
		vm.Close()
		return nil, nil, err
	}
	return vm, p, nil
}

func (m *machine) current() runtime.Instance {
	i := m.instance
	i.Retire = m.restoreFailures >= maxRestoreFailures
	i.Reduced = m.reduced
	i.Standby = m.standby || m.operation == "reclaim" || m.operation == "restore"
	i.Maintenance = m.operation == "boot" || m.operation == "prepare" || m.operation == "withdraw" || m.operation == "migrate" || m.operation == "resize" || m.operation == "adjust"
	select {
	case <-m.gw.Done():
		i.Exited = true
	default:
	}
	return i
}

func (r *Runtime) List(ctx context.Context) ([]runtime.Instance, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]runtime.Instance, 0, len(r.vms))
	for _, m := range r.vms {
		out = append(out, m.current())
	}
	return out, ctx.Err()
}

// StartupTiming reports sequential phases in microseconds. PreparedUS and
// FirstDispatchUS are cumulative from gateway creation. Only template launches
// pass through the activation fence. A cold guest is probed by the pool.
type StartupTiming struct {
	GatewayUS       int64                  `json:"gateway_us"`
	LaunchUS        int64                  `json:"launch_us"`
	BootReadyUS     int64                  `json:"boot_ready_us,omitempty"`
	CaptureUS       int64                  `json:"capture_us,omitempty"`
	Restore         snapshot.RestoreTiming `json:"restore,omitzero"`
	ActivateUS      int64                  `json:"activate_us,omitempty"`
	ReadyCheckUS    int64                  `json:"ready_check_us,omitempty"`
	CapacityUS      int64                  `json:"capacity_us,omitempty"`
	PreparedUS      int64                  `json:"prepared_us,omitempty"`
	FirstDispatchUS int64                  `json:"first_dispatch_us,omitempty"`
}

type Info struct {
	Timing        StartupTiming    `json:"timing"`
	Startup       string           `json:"startup"`
	LastMigration *MigrationTiming `json:"last_migration,omitempty"`
	SnapshotBytes int64            `json:"snapshot_bytes,omitempty"`
	ID            string           `json:"id"`
	UID           string           `json:"uid"`
	Host          string           `json:"host"`
	Pressure      *PressureStatus  `json:"pressure,omitempty"`
	Operation     string           `json:"operation,omitempty"`
	Standby       bool             `json:"standby"`
	Retiring      bool             `json:"retiring,omitempty"`
	Exited        bool             `json:"exited"`
	MaxCPUs       int              `json:"max_cpus"`
	MaxMemoryMiB  int64            `json:"max_memory_mib"`
	Forwards      map[int]string   `json:"forwards,omitempty"`
}

func (r *Runtime) Inventory() []Info {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]Info, 0, len(r.vms))
	for _, m := range r.vms {
		i := m.current()
		info := Info{Timing: m.timing, ID: i.ID, UID: i.UID, Host: m.host, Startup: m.startup, SnapshotBytes: m.snapshotBytes, Operation: m.operation, Standby: i.Standby, Retiring: i.Retire, Exited: i.Exited,
			MaxCPUs: m.spec.CPUs, MaxMemoryMiB: m.spec.MemoryMiB, Forwards: map[int]string{}}
		if m.lastMigration != nil {
			migration := *m.lastMigration
			if migration.QMPDowntimeMS != nil {
				ms := *migration.QMPDowntimeMS
				migration.QMPDowntimeMS = &ms
			}
			info.LastMigration = &migration
		}
		if m.auto != nil {
			stats := m.auto.stats
			if stats.State != "unavailable" {
				stats.Reason = ""
			}
			info.Pressure = &stats
		}
		for _, port := range r.config.Ports {
			info.Forwards[port] = m.gw.Address(port)
		}
		out = append(out, info)
	}
	sort.Slice(out, func(a, b int) bool { return out[a].ID < out[b].ID })
	return out
}

// Serialize maintenance with deletion per worker. The inventory stays
// responsive during pre-copy, and existing task contexts stay alive.
func (r *Runtime) begin(ctx context.Context, id, uid, op string) (*machine, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	// Let read-only sampling finish instead of returning intermittent
	// conflicts to API clients. An actual adjustment still owns the VM.
	if m := r.vms[id]; m != nil && m.instance.UID == uid && (m.operation == "sample" || m.operation == "boot") {
		if err := r.waitReadLocked(ctx, m); err != nil {
			return nil, err
		}
	}
	return r.beginLocked(id, uid, op)
}

// Read-only API queries and sampling share the monitor. Drop the lock
// while waiting and revalidate the machine afterwards.
func (r *Runtime) waitReadLocked(ctx context.Context, m *machine) error {
	done := m.done
	r.mu.Unlock()
	select {
	case <-ctx.Done():
	case <-done:
	}
	r.mu.Lock()
	return ctx.Err()
}

// Only a command that may actually change the guest starts a new settling
// period. Rejected requests must not suppress a busy guest's growth.
func (r *Runtime) changing(m *machine) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if m.auto != nil {
		m.auto.revision++
		m.auto.stats.State = "paused"
	}
}

func (r *Runtime) beginLocked(id, uid, op string) (*machine, error) {
	m := r.vms[id]
	if m == nil {
		return nil, ErrMissing
	}
	if r.closed || m.operation != "" || m.instance.UID != uid || m.current().Exited || m.restoreFailures >= maxRestoreFailures {
		return nil, ErrConflict
	}
	m.operation = op
	m.done = make(chan struct{})
	return m, nil
}

func (r *Runtime) Changes() <-chan struct{} { return r.changes }

func (r *Runtime) end(m *machine) {
	r.mu.Lock()
	defer r.mu.Unlock()
	op := m.operation
	m.operation = ""
	close(m.done)
	// Reading metrics and inspecting resources must not create feedback.
	switch op {
	case "boot", "prepare", "restore", "reclaim", "migrate", "adjust", "resize":
		select {
		case r.changes <- struct{}{}:
		default:
		}
	}
}

// CancelPending fences a failed boot even if Linux never brought up the
// supervisor. Without extra port forwards the only route to work is a
// dispatch guard. A single previous guard permanently rules out withdrawal.
func (r *Runtime) CancelPending(ctx context.Context, i runtime.Instance) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	r.mu.Lock()
	m := r.vms[i.ID]
	if m == nil || m.dispatchVersion != 0 || len(r.config.Ports) != 0 {
		r.mu.Unlock()
		return ErrConflict
	}
	m, err := r.beginLocked(i.ID, i.UID, "withdraw")
	r.mu.Unlock()
	if err != nil {
		return err
	}
	defer r.end(m)
	// Drop the worker link. The normal terminal cleanup still holds the UID
	// and the node reservation until Delete has reaped the machine.
	m.gw.Close()
	return nil
}

func (r *Runtime) Delete(ctx context.Context, i runtime.Instance) error {
	r.lifecycle.Lock()
	defer r.lifecycle.Unlock()
	r.mu.Lock()
	m := r.vms[i.ID]
	if m == nil {
		r.mu.Unlock()
		return nil
	}
	if i.UID != m.instance.UID || m.operation != "" || !m.current().Exited {
		r.mu.Unlock()
		return ErrConflict
	}
	// Keep the terminal UID visible until its listeners and node session
	// are retired. Inventory must never report zero with a live forward.
	m.operation = "release"
	r.mu.Unlock()
	m.stopPressure()
	m.gw.Close()
	err := m.running.Close()
	r.mu.Lock()
	delete(r.vms, i.ID)
	r.mu.Unlock()
	return err
}

func (r *Runtime) Close() error {
	r.lifecycle.Lock()
	defer r.lifecycle.Unlock()
	r.mu.Lock()
	if r.closed {
		r.mu.Unlock()
		return nil
	}
	r.closed = true
	all := r.vms
	for _, m := range all {
		if m.cancelBoot != nil {
			m.cancelBoot()
		}
	}
	r.mu.Unlock()
	if r.stopBalance != nil {
		r.stopBalance()
	}
	var err error
	for _, m := range all {
		m.stopPressure()
		if m.done != nil {
			<-m.done
		}
		m.gw.Close()
		err = errors.Join(err, m.running.Close())
	}
	if r.template != nil && r.template.image != nil {
		err = errors.Join(err, r.template.image.Close())
	}
	r.mu.Lock()
	r.vms = nil
	r.mu.Unlock()
	return err
}

func (r *Runtime) reserve(ctx context.Context, m *machine, reclaim bool) (func(), error) {
	release, err := r.worker.Reserve(ctx, m.instance, reclaim)
	if err != nil {
		return nil, fmt.Errorf("%w: could not reserve worker", ErrConflict)
	}
	return func() {
		if err := release(); err != nil {
			slog.Warn("worker reservation release not confirmed", "worker", m.instance.ID, "error", err)
		}
	}, nil
}

// Register the dispatch under the same mutex as maintenance. A ready status
// observed before this point cannot authorize a shrink around a new request.
func (r *Runtime) BeginDispatch(instance runtime.Instance) (func(), bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	m := r.vms[instance.ID]
	if r.closed || m == nil || m.instance.UID != instance.UID {
		return nil, false
	}
	i := m.current()
	if i.Exited || i.Retire || i.Maintenance || i.Standby || i.Reduced {
		return nil, false
	}
	// A dispatch reservation precedes assignment. The request may still cancel.
	if m.timing.FirstDispatchUS == 0 && !m.created.IsZero() {
		m.timing.FirstDispatchUS = time.Since(m.created).Microseconds()
	}
	m.requests++
	m.dispatchVersion++
	return func() {
		r.mu.Lock()
		defer r.mu.Unlock()
		m.requests--
		m.dispatchVersion++
	}, true
}
