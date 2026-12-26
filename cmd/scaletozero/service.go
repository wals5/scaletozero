package main

import (
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"net"
	"strconv"
	"time"

	"github.com/wals5/scaletozero/internal/protocol"
)

// The public application listener and per-worker loopback port are distinct.
// Dynamic engine ports let local processes share one network namespace.
type serviceFlags struct {
	listen, protocol, probe, exec string
	port, maxPending              int
	wait                          time.Duration
}

func (s *serviceFlags) bind(f *flag.FlagSet) {
	f.StringVar(&s.listen, "endpoint", "127.0.0.1:8080", "stable HTTP service listener")
	f.StringVar(&s.protocol, "endpoint-protocol", "http", "service protocol (http)")
	f.IntVar(&s.port, "engine-port", 0, "worker service port, 0 allocates a port for {port}")
	f.StringVar(&s.probe, "probe", "http", "readiness check: http, tcp or exec")
	f.StringVar(&s.exec, "probe-exec", "", "readiness argv as a JSON array")
	f.IntVar(&s.maxPending, "max-pending", 256, "maximum number of waiting requests")
	f.DurationVar(&s.wait, "wait-timeout", 0, "maximum wait for capacity (defaults to startup timeout)")
}

func (s serviceFlags) args() []string {
	a := []string{"--adapter=service", "--engine-addr=127.0.0.1:" + strconv.Itoa(s.port), "--probe=" + s.probe}
	if s.exec != "" {
		a = append(a, "--probe-exec="+s.exec)
	}
	return a
}

func (c *config) validateService(f *flag.FlagSet) error {
	set := make(map[string]bool)
	f.Visit(func(fl *flag.Flag) { set[fl.Name] = true })
	if set["vm-image"] && (c.vmImage == "" || set["vm-initrd"]) {
		return errors.New("--vm-image requires an image and cannot be combined with --vm-initrd")
	}
	if c.adapter != "service" {
		for _, name := range []string{"endpoint", "endpoint-protocol", "engine-port", "probe", "probe-exec", "max-pending", "wait-timeout"} {
			if set[name] {
				return fmt.Errorf("--%s requires --adapter=service", name)
			}
		}
		return nil
	}
	for _, name := range []string{"work-path", "drain-path", "db", "adopt-legacy-db", "max-attempts", "vm-ports"} {
		if set[name] {
			return fmt.Errorf("--%s is unsupported for HTTP services", name)
		}
	}
	s := &c.service
	if s.protocol != "http" {
		return errors.New("only endpoint.protocol http is supported")
	}
	_, port, err := net.SplitHostPort(s.listen)
	n, e := strconv.ParseUint(port, 10, 16)
	if err != nil || e != nil || n != 0 && s.listen == c.listen {
		return errors.New("provide a separate endpoint.listen host:port for application traffic")
	}
	if !set["wait-timeout"] {
		s.wait = c.policy.StartupTimeout
	}
	if s.wait <= 0 || s.maxPending <= 0 {
		return errors.New("endpoint wait timeout and max pending requests must be positive")
	}
	if s.port < 0 || s.port > 65535 || s.port == 9090 && c.runtime != "local" || s.port == 9091 && c.runtime == "vm" {
		return errors.New("invalid or reserved engine port")
	}
	if c.runtime == "local" && s.port != 0 {
		if !set["max-workers"] {
			c.policy.MaxWorkers = 1
		}
		if c.policy.MaxWorkers != 1 {
			return errors.New("fixed local engine ports require maxWorkers: 1. Use {port} for multiple workers")
		}
		if n != 0 && int(n) == s.port {
			return errors.New("engine and endpoint must use different local ports")
		}
		if _, port, _ := net.SplitHostPort(c.listen); port == strconv.Itoa(s.port) {
			return errors.New("engine and management API must use different local ports")
		}
	}
	if s.probe != "http" && set["ready-path"] {
		return errors.New("--ready-path requires an HTTP readiness probe")
	}
	var argv []string
	if set["probe-exec"] && (s.probe != "exec" || json.Unmarshal([]byte(s.exec), &argv) != nil) {
		return errors.New("--probe-exec requires --probe=exec and a JSON argument array")
	}
	return protocol.ValidateProbe(s.probe, argv)
}
