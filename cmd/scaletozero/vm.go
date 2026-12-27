package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/wals5/scaletozero/internal/protocol"
	"github.com/wals5/scaletozero/internal/scaling/pressure"
	"github.com/wals5/scaletozero/internal/vm/node"
	"github.com/wals5/scaletozero/internal/vmruntime"
)

type vmFlags struct {
	local             node.Local
	hosts, env, ports string
	snapshotDir       string
	cpus              int
	memory            int64
	idle              vmruntime.Size
	auto              bool
	pressure          pressure.Policy
}

func (v *vmFlags) bind(f *flag.FlagSet, dir string) {
	f.StringVar(&v.local.QEMU, "vm-qemu", "qemu-system-x86_64", "QEMU for the network gateway and local VMs")
	f.StringVar(&v.local.Kernel, "vm-kernel", filepath.Join(dir, "vm", "bzImage"), "local VM kernel")
	f.StringVar(&v.local.Initrd, "vm-initrd", filepath.Join(dir, "vm", "initramfs.cpio.gz"), "local VM initramfs")
	f.StringVar(&v.local.Accel, "vm-accel", "kvm", "local VM accelerator (kvm or tcg)")
	f.IntVar(&v.cpus, "vm-cpus", 2, "initial and maximum virtual CPUs per worker")
	f.Int64Var(&v.memory, "vm-memory-mib", 512, "initial and maximum memory per VM in MiB")
	f.IntVar(&v.idle.CPUs, "vm-idle-cpus", 1, "CPUs in automatic standby")
	f.Int64Var(&v.idle.MemoryMiB, "vm-idle-memory-mib", 256, "memory in automatic standby (MiB)")
	f.BoolVar(&v.auto, "vm-auto-resize", false, "adapt CPU and memory to guest pressure during work")
	f.IntVar(&v.pressure.Min.CPUs, "vm-min-cpus", 1, "minimum online CPUs during automatic active resizing")
	f.Int64Var(&v.pressure.Min.MemoryMiB, "vm-min-memory-mib", 256, "minimum active memory in MiB")
	f.DurationVar(&v.pressure.Interval, "vm-pressure-interval", 2*time.Second, "guest resource sampling interval")
	f.DurationVar(&v.pressure.DownAfter, "vm-scale-down-after", time.Minute, "continuous low pressure required before a reduction")
	f.DurationVar(&v.pressure.Cooldown, "vm-resize-cooldown", 30*time.Second, "settling time after an adjustment")
	f.StringVar(&v.snapshotDir, "vm-snapshot-dir", "", "existing directory for a reusable worker snapshot (off by default)")
	f.StringVar(&v.hosts, "vm-hosts", "", "remote VM host registry JSON (default: local QEMU)")
	f.StringVar(&v.env, "vm-env", "", "comma-separated names of engine environment variables to forward")
	f.StringVar(&v.ports, "vm-ports", "", "debug-only guest TCP forwards (bypass activity tracking, incompatible with snapshot, auto-resize or standby)")
}

// A tuning flag must never silently select a disabled controller.
func (v vmFlags) validateOptions(flags *flag.FlagSet, backend string, standbyAfter time.Duration) error {
	var err error
	flags.Visit(func(f *flag.Flag) {
		if err != nil {
			return
		}
		if backend != "vm" && strings.HasPrefix(f.Name, "vm-") {
			err = fmt.Errorf("--%s requires --runtime=vm", f.Name)
			return
		}
		switch f.Name {
		case "vm-min-cpus", "vm-min-memory-mib", "vm-pressure-interval", "vm-scale-down-after", "vm-resize-cooldown":
			if !v.auto {
				err = fmt.Errorf("--%s requires --vm-auto-resize", f.Name)
			}
		case "vm-idle-cpus", "vm-idle-memory-mib":
			if standbyAfter == 0 {
				err = fmt.Errorf("--%s requires --vm-standby-after", f.Name)
			}
		}
	})
	return err
}

func (c config) virtualMachines() (*vmruntime.Runtime, error) {
	v := c.vm
	cfg := vmruntime.Config{SnapshotDir: v.snapshotDir, StartupTimeout: c.policy.StartupTimeout,
		QEMU: v.local.QEMU, Token: c.workerToken, Args: c.workerArgs(":9090"),
		CPUs: v.cpus, MemoryMiB: v.memory, Hosts: map[string]node.Host{}}
	if v.auto {
		cfg.Pressure = &v.pressure
	}
	if c.policy.StandbyAfter > 0 {
		if v.idle == (vmruntime.Size{}) {
			return nil, errors.New("provide a positive standby size")
		}
		cfg.IdleSize = v.idle
	}
	if _, err := exec.LookPath(cfg.QEMU); err != nil {
		return nil, err
	}
	if c.adapter == "command" || c.forwardStorage {
		names := strings.Split(v.env, ",")
		if v.env == "" {
			names = nil
		}
		for _, key := range []string{"STZ_S3_ENDPOINT", "STZ_S3_BUCKET", "STZ_S3_REGION", "AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "AWS_SESSION_TOKEN"} {
			if _, ok := os.LookupEnv(key); ok && !slices.Contains(names, key) {
				names = append(names, key)
			}
		}
		v.env = strings.Join(names, ",")
	}
	if v.env != "" {
		for _, name := range strings.Split(v.env, ",") {
			value, ok := os.LookupEnv(name)
			if !ok || name == "STZ_API_TOKEN" || name == protocol.TokenEnv || name == "STZ_ENGINE_ADDR" {
				return nil, fmt.Errorf("missing or reserved guest variable %q", name)
			}
			cfg.Env = append(cfg.Env, name+"="+value)
		}
	}
	if v.ports != "" {
		for _, p := range strings.Split(v.ports, ",") {
			n, err := strconv.Atoi(p)
			if err != nil {
				return nil, err
			}
			cfg.Ports = append(cfg.Ports, n)
		}
	}
	if v.hosts == "" {
		if err := v.local.Validate(); err != nil {
			return nil, err
		}
		cfg.Initial = "local"
		cfg.Hosts[cfg.Initial] = v.local
	} else if err := loadNodes(v.hosts, &cfg); err != nil {
		return nil, err
	}
	if c.check && v.hosts != "" {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if err := cfg.CheckPlacement(ctx); err != nil {
			return nil, err
		}
		for name, host := range cfg.Hosts {
			probe, ok := host.(interface{ Check(context.Context) error })
			if !ok {
				return nil, fmt.Errorf("cannot preflight host %s", name)
			}
			if err := probe.Check(ctx); err != nil {
				return nil, fmt.Errorf("VM host %s: %w", name, err)
			}
		}
	}
	return vmruntime.New(cfg)
}

type hostRegistry struct {
	Placement string            `json:"placement,omitempty"`
	Initial   string            `json:"initial"`
	Fallbacks []string          `json:"fallbacks,omitempty"`
	Nodes     map[string]string `json:"nodes"`
	CA        string            `json:"ca"`
	Cert      string            `json:"cert"`
	Key       string            `json:"key"`
}

func loadNodes(path string, cfg *vmruntime.Config) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()
	var file hostRegistry
	d := json.NewDecoder(f)
	d.DisallowUnknownFields()
	if d.Decode(&file) != nil || d.Decode(new(any)) != io.EOF || file.Nodes[file.Initial] == "" {
		return errors.New("invalid VM host registry")
	}
	resolve := func(p string) string {
		if filepath.IsAbs(p) {
			return p
		}
		return filepath.Join(filepath.Dir(path), p)
	}
	cfg.Initial, cfg.Fallbacks = file.Initial, file.Fallbacks
	cfg.Placement = file.Placement
	for name, endpoint := range file.Nodes {
		h, err := node.NewRemote(endpoint, resolve(file.CA), resolve(file.Cert), resolve(file.Key))
		if err != nil {
			return fmt.Errorf("VM host %s: %w", name, err)
		}
		cfg.Hosts[name] = h
	}
	return nil
}
