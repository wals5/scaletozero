package main

import (
	"slices"
	"testing"
)

func TestFlags(t *testing.T) {
	t.Setenv("STZ_API_TOKEN", "")
	t.Setenv("STZ_WORKER_TOKEN", "")
	for _, args := range [][]string{{}, {"--listen=:7070", "x"}, {"--db=", "x"}, {"--interval=0", "x"}, {"--slots=0", "x"}, {"--runtime=other", "x"}, {"--runtime=kubernetes", "x"}} {
		if _, err := parse(args); err == nil {
			t.Errorf("accepted %v", args)
		}
	}
	c, err := parse([]string{"--slots=2", "--", "engine", "--slots=4", "an arg"})
	if err != nil || c.workerToken == "" || c.policy.Slots != 2 {
		t.Fatal(err)
	}
	args := c.workerArgs(":9090")
	if !slices.Equal(args[len(args)-4:], []string{"--", "engine", "--slots=4", "an arg"}) {
		t.Fatal(args)
	}
	t.Setenv("STZ_API_TOKEN", "api")
	t.Setenv("STZ_WORKER_TOKEN", "worker")
	if _, err := parse([]string{"--listen=:7070", "--runtime=kubernetes", "--", "/engine"}); err != nil {
		t.Fatal(err)
	}
	t.Setenv("STZ_WORKER_TOKEN", "api")
	if _, err := parse([]string{"engine"}); err == nil {
		t.Fatal("allowed shared token")
	}
}

func TestVMFlags(t *testing.T) {
	t.Setenv("STZ_API_TOKEN", "api")
	t.Setenv("STZ_WORKER_TOKEN", "")
	for _, flag := range []string{"--vm-ports=9090", "--vm-ports=invalid", "--vm-env=STZ_API_TOKEN", "--vm-hosts=missing", "--vm-cpus=99"} {
		c, err := parse([]string{"--runtime=vm", "--vm-qemu=/bin/false", "--vm-kernel=../../go.mod", "--vm-initrd=../../go.mod", "--vm-accel=tcg", flag, "--", "/object-worker"})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := c.virtualMachines(); err == nil {
			t.Errorf("accepted %s", flag)
		}
	}
}

func TestVMStandbyFlags(t *testing.T) {
	t.Setenv("STZ_API_TOKEN", "api")
	t.Setenv("STZ_WORKER_TOKEN", "")
	for _, args := range [][]string{
		{"--vm-standby-after=1s"},
		{"--runtime=vm", "--vm-standby-after=-1s"},
		{"--runtime=vm", "--vm-standby-after=60s"},
	} {
		if _, err := parse(append(args, "--", "/engine")); err == nil {
			t.Fatal("invalid standby interval", args)
		}
	}
	launch := []string{"--runtime=vm", "--vm-qemu=/bin/false", "--vm-kernel=../../go.mod", "--vm-initrd=../../go.mod", "--vm-accel=tcg", "--vm-standby-after=5s"}
	for _, tc := range []struct {
		flags []string
		valid bool
	}{
		{nil, true},
		{[]string{"--vm-idle-cpus=2", "--vm-idle-memory-mib=384"}, true},
		{[]string{"--vm-idle-cpus=1", "--vm-idle-memory-mib=512"}, true},
		{[]string{"--vm-idle-cpus=3"}, false},
		{[]string{"--vm-idle-cpus=0", "--vm-idle-memory-mib=0"}, false},
		{[]string{"--vm-idle-memory-mib=255"}, false},
		{[]string{"--vm-idle-cpus=2", "--vm-idle-memory-mib=512"}, false},
	} {
		args := append(launch, tc.flags...)
		cfg, err := parse(append(args, "--", "/engine"))
		if err != nil {
			t.Fatal(err)
		}
		r, err := cfg.virtualMachines()
		if r != nil {
			r.Close()
		}
		if (err == nil) != tc.valid {
			t.Fatalf("flags %v: %v", tc.flags, err)
		}
	}
}

func TestPressureFlags(t *testing.T) {
	t.Setenv("STZ_WORKER_TOKEN", "worker")
	t.Setenv("STZ_API_TOKEN", "api")
	for _, flags := range [][]string{
		{"--vm-auto-resize"}, {"--runtime=kubernetes", "--vm-auto-resize"},
		{"--vm-cpus=2"}, {"--runtime=kubernetes", "--vm-memory-mib=512"},
		{"--runtime=vm", "--vm-idle-memory-mib=320"},
		{"--vm-min-cpus=1"}, {"--vm-min-memory-mib=256"}, {"--vm-pressure-interval=2s"},
		{"--runtime=vm", "--vm-auto-resize=false", "--vm-scale-down-after=1m"}, {"--vm-resize-cooldown=30s"},
	} {
		if _, err := parse(append(flags, "--", "/engine")); err == nil {
			t.Errorf("silently ignored %v", flags)
		}
	}
	launch := []string{"--runtime=vm", "--vm-qemu=/bin/false", "--vm-kernel=../../go.mod", "--vm-initrd=../../go.mod", "--vm-accel=tcg", "--vm-auto-resize"}
	for _, tc := range []struct {
		flags []string
		valid bool
	}{
		{nil, true}, {[]string{"--vm-min-cpus=2"}, true}, {[]string{"--vm-min-memory-mib=512"}, true},
		{[]string{"--vm-cpus=1", "--vm-memory-mib=256"}, false},
		{[]string{"--vm-min-cpus=3"}, false}, {[]string{"--vm-min-memory-mib=513"}, false},
		{[]string{"--vm-pressure-interval=99ms"}, false}, {[]string{"--vm-scale-down-after=7s"}, false},
		{[]string{"--vm-resize-cooldown=3s"}, false},
		{[]string{"--vm-standby-after=10s", "--vm-min-memory-mib=448", "--vm-idle-memory-mib=384"}, true},
	} {
		args := append(launch, tc.flags...)
		cfg, err := parse(append(args, "--", "/engine"))
		if err != nil {
			t.Fatal(err)
		}
		r, err := cfg.virtualMachines()
		if r != nil {
			r.Close()
		}
		if (err == nil) != tc.valid {
			t.Fatalf("flags %v: %v", tc.flags, err)
		}
	}
}

func TestVMWakeFlags(t *testing.T) {
	t.Setenv("STZ_API_TOKEN", "api")
	t.Setenv("STZ_WORKER_TOKEN", "worker")
	dir := t.TempDir()
	for _, flags := range [][]string{
		{"--vm-snapshot-dir=" + dir}, {"--runtime=kubernetes", "--vm-warm-pool=1"},
		{"--runtime=vm", "--vm-warm-pool=-1"}, {"--runtime=vm", "--vm-warm-pool=2", "--max-workers=1"},
		{"--runtime=vm", "--vm-warm-pool=1", "--vm-standby-after=10s"},
	} {
		if _, err := parse(append(flags, "--", "/engine")); err == nil {
			t.Error("unexpected mode", flags)
		}
	}
	for _, tc := range []struct {
		dir   string
		valid bool
	}{{dir, true}, {dir + "/missing", false}, {"../../go.mod", false}} {
		cfg, err := parse([]string{"--runtime=vm", "--vm-qemu=/bin/false", "--vm-kernel=../../go.mod", "--vm-initrd=../../go.mod", "--vm-accel=tcg", "--vm-snapshot-dir=" + tc.dir, "--vm-warm-pool=1", "--", "/engine"})
		if err != nil {
			t.Fatal(err)
		}
		rt, err := cfg.virtualMachines()
		if rt != nil {
			rt.Close()
		}
		if (err == nil) != tc.valid {
			t.Fatal(tc, err)
		}
	}
}
