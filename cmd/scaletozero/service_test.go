package main

import (
	"github.com/wals5/scaletozero/internal/poolconfig"
	"slices"
	"testing"
)

func TestServiceConfig(t *testing.T) {
	t.Setenv("STZ_WORKER_TOKEN", "test")
	t.Setenv("STZ_API_TOKEN", "")
	cfg, err := poolconfig.Decode([]byte(`runtime: {type: vm}
engine:
  adapter: service
  command: [hello, "{port}"]
  image: query:1
  port: 8000
  readiness: {exec: [echo, 'a,b']}
endpoint: {listen: ":8080", protocol: http, maxPending: 3}
scaling: {concurrency: 2, minWorkers: 0}
resources: {cpu: {min: 1, max: 2}}
startup: {mode: snapshot, timeout: 3s}`))
	if err != nil {
		t.Fatal(err)
	}
	c, err := parse(cfg.Args)
	if err != nil {
		t.Fatal(err)
	}
	if !c.vm.auto || c.service.maxPending != 3 || c.service.wait != c.policy.StartupTimeout || c.policy.Slots != 2 || c.vm.snapshotDir != "." || c.vmImage != "query:1" {
		t.Fatal(cfg.Args)
	}
	for _, arg := range []string{"--adapter=service", "--engine-addr=127.0.0.1:8000", "--probe=exec", `--probe-exec=["echo","a,b"]`} {
		if !slices.Contains(c.workerArgs(":9090"), arg) {
			t.Fatal(arg)
		}
	}
	for _, args := range [][]string{
		{"--endpoint=bad"}, {"--max-pending=0"}, {"--endpoint-protocol=tcp"}, {"--wait-timeout=0"}, {"--startup-timeout=0"},
		{"--db=test"}, {"--runtime=vm", "--vm-ports=8001"}, {"--work-path=/unused"}, {"--drain-path=/x"},
		{"--engine-port=8000", "--max-workers=2"}, {"--engine-port=8080"}, {"--engine-port=-1"},
		{"--runtime=vm", "--vm-image=a", "--vm-initrd=b"}, {"--runtime=vm", "--engine-port=9091"},
		{"--probe=oops"}, {"--probe=tcp", "--ready-path=/ready"}, {"--probe=exec"}, {"--probe-exec=4"},
	} {
		if _, err := parse(append(append([]string{"--adapter=service"}, args...), "--", "/test")); err == nil {
			t.Error("accepted", args)
		}
	}
	for _, key := range []string{"--endpoint=localhost:9090", "--probe=tcp", "--engine-port=50"} {
		if _, err := parse([]string{key, "--", "/test"}); err == nil {
			t.Error("accepted", key)
		}
	}
}
