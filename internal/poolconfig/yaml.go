// Package poolconfig maps the user-facing YAML schema to the same options as
// the controller CLI. Runtime defaults and cross-field validation live there.
package poolconfig

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"sort"
	"strconv"
	"strings"

	"gopkg.in/yaml.v3"
	"k8s.io/apimachinery/pkg/api/resource"
)

type Config struct {
	Args []string
	Env  map[string]string
}

var fields = map[string]string{
	"name": "name", "listen": "listen", "database": "db", "adoptLegacyDatabase": "adopt-legacy-db",
	"runtime.type": "runtime", "runtime.accel": "vm-accel", "runtime.qemu": "vm-qemu", "runtime.kernel": "vm-kernel", "runtime.initrd": "vm-initrd", "runtime.hosts": "vm-hosts", "runtime.ports": "vm-ports",
	"runtime.namespace": "namespace", "runtime.pool": "pool", "runtime.tokenSecret": "token-secret", "runtime.wrapperImage": "wrapper-image",
	"engine.files": "engine-file", "engine.adapter": "adapter", "engine.revision": "engine-revision", "engine.command": "", "engine.env": "vm-env", "engine.image": "image", "engine.secret": "engine-secret",
	"engine.readyPath": "ready-path", "engine.workPath": "work-path", "engine.drainPath": "drain-path",
	"scaling.maxWorkers": "max-workers", "scaling.slots": "slots", "scaling.idleTimeout": "idle-timeout", "scaling.interval": "interval",
	"scaling.vertical.enabled": "vm-auto-resize", "scaling.vertical.interval": "vm-pressure-interval", "scaling.vertical.cooldown": "vm-resize-cooldown", "scaling.vertical.downAfter": "vm-scale-down-after",
	"scaling.standby.after": "vm-standby-after", "scaling.standby.cpu": "vm-idle-cpus", "scaling.standby.memory": "vm-idle-memory-mib",
	"resources.cpu.max": "vm-cpus", "resources.cpu.min": "vm-min-cpus", "resources.memory.max": "vm-memory-mib", "resources.memory.min": "vm-min-memory-mib",
	"resources.cpu.request": "cpu", "resources.memory.request": "memory",
	"startup.snapshotDir": "vm-snapshot-dir", "startup.warmPool": "vm-warm-pool",
	"jobs.maxAttempts": "max-attempts", "jobs.timeout": "work-timeout",
	"storage.type": "", "storage.root": "command-root", "storage.endpoint": "", "storage.bucket": "", "storage.region": "",
}
var s3 = map[string]string{"storage.endpoint": "STZ_S3_ENDPOINT", "storage.bucket": "STZ_S3_BUCKET", "storage.region": "STZ_S3_REGION"}

func flatten(mapping *yaml.Node, prefix string, values map[string]*yaml.Node) error {
	if mapping.Kind != yaml.MappingNode || len(mapping.Content) == 0 {
		return fmt.Errorf("line %d: expected a nonempty mapping", mapping.Line)
	}
	seen := map[string]bool{}
	for i := 0; i < len(mapping.Content); i += 2 {
		k, v := mapping.Content[i], mapping.Content[i+1]
		key := prefix + k.Value
		if k.Kind != yaml.ScalarNode || k.Tag != "!!str" || strings.Contains(k.Value, ".") || k.Value == "" {
			return fmt.Errorf("line %d: expected a field name", k.Line)
		}
		if seen[key] {
			return fmt.Errorf("line %d: duplicate field %s", k.Line, key)
		}
		seen[key] = true
		if _, ok := fields[key]; ok {
			if v.Kind == yaml.AliasNode || v.Tag == "!!null" {
				return fmt.Errorf("line %d: %s needs a value", k.Line, key)
			}
			values[key] = v
			continue
		}
		known := false
		for f := range fields {
			if strings.HasPrefix(f, key+".") {
				known = true
				break
			}
		}
		if !known {
			return fmt.Errorf("line %d: unknown field %s", k.Line, key)
		}
		if err := flatten(v, key+".", values); err != nil {
			return err
		}
	}
	return nil
}

func list(key string, n *yaml.Node) ([]string, error) {
	if n == nil || n.Kind != yaml.SequenceNode || len(n.Content) == 0 {
		return nil, fmt.Errorf("%s must be a nonempty list", key)
	}
	var out []string
	for _, a := range n.Content {
		if a.Kind != yaml.ScalarNode || a.Value == "" || (a.Tag != "!!str" && !(key == "runtime.ports" && a.Tag == "!!int")) || (key != "engine.command" && strings.Contains(a.Value, ",")) {
			return nil, fmt.Errorf("line %d: invalid %s entry, quote command arguments", a.Line, key)
		}
		out = append(out, a.Value)
	}
	return out, nil
}

func Decode(data []byte) (Config, error) {
	cfg := Config{Env: map[string]string{}}
	var doc yaml.Node
	d := yaml.NewDecoder(bytes.NewReader(data))
	if err := d.Decode(&doc); err != nil {
		return cfg, fmt.Errorf("read pool YAML: %w", err)
	}
	if d.Decode(new(yaml.Node)) != io.EOF {
		return cfg, errors.New("expected one YAML document")
	}
	m := map[string]*yaml.Node{}
	if err := flatten(doc.Content[0], "", m); err != nil {
		return cfg, err
	}
	cmd, err := list("engine.command", m["engine.command"])
	if err != nil {
		return cfg, err
	}
	delete(m, "engine.command")
	keys := make([]string, 0, len(m))
	for key := range m {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	for _, key := range keys {
		v := m[key]
		if key == "engine.files" {
			files, err := list(key, v)
			if err != nil {
				return cfg, err
			}
			for _, path := range files {
				cfg.Args = append(cfg.Args, "--engine-file="+path)
			}
			continue
		}
		value := v.Value
		if key == "engine.env" || key == "runtime.ports" {
			entries, err := list(key, v)
			if err != nil {
				return cfg, err
			}
			value = strings.Join(entries, ",")
		} else if v.Kind != yaml.ScalarNode || strings.TrimSpace(value) == "" {
			return cfg, fmt.Errorf("line %d: %s needs a scalar value", v.Line, key)
		}
		if key == "storage.type" {
			continue
		}
		if env := s3[key]; env != "" {
			cfg.Env[env] = value
			continue
		}
		if strings.HasSuffix(fields[key], "-memory-mib") {
			q, err := resource.ParseQuantity(value)
			if err != nil || q.Sign() <= 0 || q.Cmp(*resource.NewQuantity(1<<40, resource.BinarySI)) > 0 || q.Cmp(*resource.NewQuantity((q.Value()>>20)<<20, resource.BinarySI)) != 0 {
				return cfg, fmt.Errorf("%s must be whole MiB, e.g. 512Mi or 2Gi", key)
			}
			value = strconv.FormatInt(q.Value()>>20, 10)
		}
		cfg.Args = append(cfg.Args, "--"+fields[key]+"="+value)
	}
	if runtime := m["runtime.type"]; runtime != nil && runtime.Value == "kubernetes" && m["storage.type"] != nil {
		return cfg, errors.New("Kubernetes storage is configured through engine.secret")
	}
	if st := m["storage.type"]; st != nil {
		switch st.Value {
		case "local":
			if m["storage.root"] == nil || len(cfg.Env) != 0 {
				return cfg, errors.New("storage.type local requires storage.root and no S3 options")
			}
		case "s3":
			if rt := m["runtime.type"]; rt != nil && rt.Value == "vm" {
				cfg.Args = append(cfg.Args, "--vm-s3=true")
			}
			if m["storage.root"] != nil {
				return cfg, errors.New("storage.root is only supported for local storage")
			}
		default:
			return cfg, errors.New("storage.type must be local or s3")
		}
	} else if m["storage.root"] != nil || len(cfg.Env) != 0 {
		return cfg, errors.New("specify storage.type as local or s3")
	}
	cfg.Args = append(append(cfg.Args, "--"), cmd...)
	return cfg, nil
}
