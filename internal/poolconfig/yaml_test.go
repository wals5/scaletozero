package poolconfig

import (
	"os"
	"slices"
	"strings"
	"testing"
)

func TestExamples(t *testing.T) {
	for file, expected := range map[string][]string{
		"local": {"--adapter=command", "--runtime=local", "--command-root=.", "--slots=1", "uppercase.py"},
		"vm":    {"--vm-memory-mib=1024", "--vm-min-memory-mib=768", "--vm-cpus=2", "--vm-auto-resize=true", "--vm-warm-pool=0"},
	} {
		b, err := os.ReadFile("../../examples/" + file + ".yaml")
		if err != nil {
			t.Fatal(err)
		}
		c, err := Decode(b)
		if err != nil {
			t.Fatal(err)
		}
		for _, option := range expected {
			if !slices.Contains(c.Args, option) {
				t.Fatal(option, c.Args)
			}
		}
	}
}
func TestSettingsAndLiteralArguments(t *testing.T) {
	data := []byte(`runtime: {type: vm, ports: [8000, 8001]}
storage: {type: s3, bucket: warehouse, endpoint: "http://storage:9000"}
engine:
  command: [/app, "--raw", "a,b", "two words", "01"]
  env: [ONE, TWO]
`)
	cfg, err := Decode(data)
	if err != nil || !slices.Equal(cfg.Args[len(cfg.Args)-6:], []string{"--", "/app", "--raw", "a,b", "two words", "01"}) || cfg.Env["STZ_S3_BUCKET"] != "warehouse" || !slices.Contains(cfg.Args, "--vm-env=ONE,TWO") || !slices.Contains(cfg.Args, "--vm-ports=8000,8001") {
		t.Fatal(cfg, err)
	}
}
func TestInvalidSettings(t *testing.T) {
	const command = "engine: {command: [/cmd]}\n"
	for _, input := range []string{
		"", "---", "!!seq [a]", "engine: {command: false}", "engine: {command: []}", "engine: {command: [python3, 10]}", "engine: {command: [null]}",
		command + "---\n" + command, command + command, command + "scaling: {maxWorker: 2}", command + "database: null", command + "runtime: []", command + "engine.command: [first]",
		command + "storage: {bucket: ignored}", command + "storage: {type: s3, root: .}", command + "storage: {type: local}", command + "storage: {type: azure}", command + "runtime: {type: kubernetes}\nstorage: {type: s3}",
		command + "resources: {memory: {max: 1.5Mi}}", command + "resources: {memory: {max: 2Ti}}", command + "runtime: {ports: []}", command + "runtime: {ports: ['8000,8001']}",
	} {
		if c, err := Decode([]byte(input)); err == nil || strings.TrimSpace(err.Error()) == "" {
			t.Errorf("invalid input %q: %+v %v", input, c, err)
		}
	}
}

func TestServiceValidation(t *testing.T) {
	for _, config := range []string{
		"scaling: {concurrency: 2, slots: 1}", "scaling: {minWorkers: 1}", "startup: {mode: cold}",
		"runtime: {type: vm}\nstartup: {mode: cold, snapshotDir: /tmp}",
		"runtime: {type: vm}\nstartup: {mode: suspended}",
		"engine: {command: [/bin/example], readiness: {tcp: false}}",
		"engine: {command: [/bin/example], readiness: {exec: []}}",
		"engine: {command: [/bin/example], readiness: {tcp: true, http: {path: /health}}}",
	} {
		if !strings.HasPrefix(config, "engine:") {
			config = "engine: {command: [engine]}\n" + config
		}
		if _, err := Decode([]byte(config)); err == nil {
			t.Error("unexpected success", config)
		}
	}
}
