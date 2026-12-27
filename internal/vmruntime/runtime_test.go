package vmruntime

import (
	"context"
	"errors"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/wals5/scaletozero/internal/scaling/pressure"
	"github.com/wals5/scaletozero/internal/vm/node"
)

func TestResizeLimits(t *testing.T) {
	now := Resources{Size{2, 512}, 224}
	for _, tc := range []struct {
		target Size
		err    error
	}{
		{Size{1, 384}, nil}, {Size{2, 512}, nil}, {Size{2, 383}, ErrConflict},
		{Size{0, 512}, ErrTarget}, {Size{3, 512}, ErrTarget}, {Size{1, 255}, ErrTarget}, {Size{1, 513}, ErrTarget},
	} {
		if got := checkSize(tc.target, now.Size, now); !errors.Is(got, tc.err) {
			t.Fatal(tc, got)
		}
	}
}

func TestDebugPortsRequireUnmanagedJobTraffic(t *testing.T) {
	cfg := Config{Hosts: map[string]node.Host{"local": node.Local{}}, Initial: "local", QEMU: "/bin/false", Token: "test", Args: []string{"--", "/engine"}, CPUs: 2, MemoryMiB: 512, Ports: []int{8080}}
	r, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	r.Close()
	for _, set := range []func(*Config){
		func(c *Config) { c.SnapshotDir = t.TempDir() },
		func(c *Config) { c.IdleSize = Size{1, 384} },
		func(c *Config) {
			c.Pressure = &pressure.Policy{Min: pressure.Size{CPUs: 1, MemoryMiB: 256}, Interval: time.Second, DownAfter: 5 * time.Second, Cooldown: 3 * time.Second}
		},
	} {
		bad := cfg
		set(&bad)
		if _, err := New(bad); err == nil || !strings.Contains(err.Error(), "--vm-ports") {
			t.Errorf("unexpected port validation: %v", err)
		}
	}
}

func TestConfiguration(t *testing.T) {
	cfg := Config{Hosts: map[string]node.Host{"local": node.Local{}}, Initial: "local", QEMU: "/bin/false", Token: "test", Args: []string{"--", "/engine"}, CPUs: 2, MemoryMiB: 512}
	for _, change := range []func(*Config){
		func(c *Config) { c.CPUs = 65 }, func(c *Config) { c.MemoryMiB = 128 }, func(c *Config) { c.Token = "" },
		func(c *Config) { c.StartupTimeout = -time.Second }, func(c *Config) { c.Initial = "absent" }, func(c *Config) { c.Ports = []int{9090} },
		func(c *Config) { c.Ports = []int{8080, 8080} },
	} {
		bad := cfg
		change(&bad)
		if _, err := New(bad); err == nil {
			t.Error("accepted invalid configuration")
		}
	}
	r, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if r.config.StartupTimeout != 90*time.Second {
		t.Fatal("unexpected direct-runtime startup default", r.config.StartupTimeout)
	}
	if _, err := r.Create(t.Context(), "bad/id"); !errors.Is(err, ErrTarget) {
		t.Fatal(err)
	}
	if _, err := r.Create(t.Context(), "worker"); err == nil {
		t.Fatal("ignored gateway failure")
	}
	if err := r.Migrate(t.Context(), "worker", "uid", "local"); !errors.Is(err, ErrMissing) {
		t.Fatal(err)
	}
	if err := r.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Create(t.Context(), "x"); !errors.Is(err, net.ErrClosed) {
		t.Fatal(err)
	}
}

func TestCancelledPoll(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err := poll(ctx, func() (bool, error) { t.Fatal("called after cancel"); return true, nil }); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}

type launchFunc func(context.Context, node.Spec) (node.Machine, error)

func (h launchFunc) Launch(ctx context.Context, spec node.Spec) (node.Machine, error) {
	return h(ctx, spec)
}

func TestPlacementOrderAndBudget(t *testing.T) {
	var calls string
	hosts := map[string]node.Host{}
	for _, name := range []string{"a", "b", "c", "unlisted"} {
		hosts[name] = launchFunc(func(ctx context.Context, spec node.Spec) (node.Machine, error) {
			calls += name
			if name == "a" {
				<-ctx.Done()
				return nil, ctx.Err()
			}
			if ctx.Err() != nil || spec.ID != "worker" {
				t.Fatal(name, spec, ctx.Err())
			}
			return nil, errors.New("unreachable")
		})
	}
	cfg := Config{Hosts: hosts, Initial: "a", QEMU: "qemu", Token: "test", Args: []string{"engine"}, CPUs: 2, MemoryMiB: 512}
	for _, invalid := range [][]string{{"a"}, {"missing"}, {"b", "b"}} {
		cfg.Fallbacks = invalid
		if _, err := New(cfg); err == nil {
			t.Fatalf("accepted invalid registry %v", invalid)
		}
	}
	cfg.Fallbacks = []string{"c", "b"}
	ctx, cancel := context.WithTimeout(t.Context(), 300*time.Millisecond)
	defer cancel()
	_, _, err := cfg.place(ctx, &node.Spec{ID: "worker"}, nil)
	if calls != "acb" || !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal(calls, err)
	}
	cancel()
	if _, _, err := cfg.place(ctx, &node.Spec{}, nil); !errors.Is(err, context.Canceled) || calls != "acb" {
		t.Fatal(calls, err)
	}
}

func TestTimingBelongsToOneWorker(t *testing.T) {
	r, m := testMachine()
	m.created = time.Now().Add(-time.Second)
	m.operation = "prepare"
	if _, ok := r.BeginDispatch(m.instance); ok || r.Inventory()[0].Timing.FirstDispatchUS != 0 {
		t.Fatal("a rejected reservation must not start the first dispatch clock")
	}
	m.operation = ""
	finish, ok := r.BeginDispatch(m.instance)
	if !ok {
		t.Fatal("first reservation rejected")
	}
	finish()
	first := r.Inventory()[0].Timing.FirstDispatchUS
	if first < 1_000_000 {
		t.Fatal("missing startup time", first)
	}
	m.created = time.Now().Add(-time.Minute)
	ms := int64(13)
	m.lastMigration = &MigrationTiming{TotalUS: 40_000, QMPDowntimeMS: &ms}
	finish, ok = r.BeginDispatch(m.instance)
	if !ok {
		t.Fatal("second reservation rejected")
	}
	finish()
	sample := r.Inventory()[0]
	sample.LastMigration.TotalUS = 0
	*sample.LastMigration.QMPDowntimeMS = 0
	got := r.Inventory()[0]
	if got.Timing.FirstDispatchUS != first || got.LastMigration.TotalUS != 40_000 || *got.LastMigration.QMPDowntimeMS != 13 {
		t.Fatal("a later request or inventory reader modified the recorded timings", got)
	}
}
