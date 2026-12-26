package main

import (
	"crypto/sha256"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"

	"github.com/wals5/scaletozero/internal/objectworker"
	"github.com/wals5/scaletozero/internal/protocol"
)

func (c *config) validateEngine(f *flag.FlagSet) error {
	if !protocol.ValidID(c.name) {
		return errors.New("invalid pool name")
	}
	if c.adapter != "command" && c.adapter != "http" && c.adapter != "service" {
		return errors.New("adapter must be http, command or service")
	}
	for _, arg := range c.engine {
		if strings.ContainsRune(arg, 0) {
			return errors.New("engine arguments cannot contain NUL")
		}
	}
	var err error
	f.Visit(func(fl *flag.Flag) {
		if err != nil {
			return
		}
		only := func(runtime string) {
			if c.runtime != runtime {
				err = fmt.Errorf("--%s requires --runtime=%s", fl.Name, runtime)
			}
		}
		switch fl.Name {
		case "namespace", "pool", "image", "engine-secret", "token-secret", "wrapper-image", "cpu", "memory":
			only("kubernetes")
		case "compute-ctl", "engine-file":
			only("local")
		case "command-root":
			if c.adapter != "command" || c.runtime != "local" || c.commandRoot == "" {
				err = errors.New("--command-root requires --runtime=local --adapter=command and an existing directory")
			}
		case "ready-path", "work-path", "drain-path":
			if c.adapter == "command" {
				err = fmt.Errorf("--%s is only supported by --adapter=http", fl.Name)
			}
		case "vm-accel", "vm-kernel", "vm-initrd", "vm-image":
			if c.vm.hosts != "" {
				err = fmt.Errorf("--%s is local to a VM node and cannot be used with --vm-hosts", fl.Name)
			}
		}
	})
	if err != nil {
		return err
	}
	if c.adapter == "command" {
		c.drainPath = "/drain"
	}
	return nil
}

// prepare runs before opening the queue. Only execution and data identity
// participate. Scheduling policy, concurrency and transient credentials do not.
func (c *config) prepare() error {
	if c.runtime == "local" {
		path, err := exec.LookPath(c.engine[0])
		if err != nil {
			return fmt.Errorf("engine executable %q: %w", c.engine[0], err)
		}
		path, err = filepath.Abs(path)
		if err != nil {
			return err
		}
		c.engine[0] = path
		if c.commandRoot != "" {
			c.commandRoot, err = filepath.Abs(c.commandRoot)
			if err != nil {
				return err
			}
			info, err := os.Stat(c.commandRoot)
			if err != nil {
				return fmt.Errorf("command root: %w", err)
			}
			if !info.IsDir() {
				return fmt.Errorf("command root %s is not a directory", c.commandRoot)
			}
		}
	}
	if c.runtime != "kubernetes" && (c.adapter == "command" || c.forwardStorage) && c.commandRoot == "" {
		store, err := objectworker.OpenS3(objectworker.S3Config{Endpoint: os.Getenv("STZ_S3_ENDPOINT"), Bucket: os.Getenv("STZ_S3_BUCKET"), AccessKey: os.Getenv("AWS_ACCESS_KEY_ID"), SecretKey: os.Getenv("AWS_SECRET_ACCESS_KEY")})
		if err != nil {
			return fmt.Errorf("configure S3 (or use --command-root for local commands): %w", err)
		}
		store.Close()
	}
	if c.runtime == "kubernetes" && c.adapter == "command" && c.kube.EngineSecret == "" {
		return errors.New("Kubernetes command mode requires --engine-secret with S3 settings")
	}
	if c.runtime == "vm" && c.vm.hosts != "" && c.engineVersion == "" {
		return errors.New("remote VM images require --engine-revision to identify the node image")
	}
	sum := sha256.New()
	manifest := []any{c.runtime, c.adapter, c.engine, c.engineVersion, c.readyPath, c.workPath, c.drainPath, c.engineFiles, c.commandRoot, c.kube.Image, c.kube.WrapperImage, c.kube.EngineSecret}
	if c.adapter == "service" {
		manifest = append(manifest, c.service.args())
	}
	if c.runtime != "kubernetes" && c.commandRoot == "" {
		manifest = append(manifest, os.Getenv("STZ_S3_ENDPOINT"), os.Getenv("STZ_S3_BUCKET"))
	}
	if err := json.NewEncoder(sum).Encode(manifest); err != nil {
		return err
	}
	var artifacts []string
	switch c.runtime {
	case "local":
		artifacts = append(artifacts, c.engine[0])
		if len(c.engineFiles) > 0 {
			artifacts = append(artifacts, c.engineFiles...)
			break
		}
		// Auto-detect the first file argument for simple interpreter commands.
		// Use --engine-file for a precise list of runtime dependencies.
		for _, arg := range c.engine[1:] {
			if strings.HasPrefix(arg, "-") {
				continue
			}
			if info, err := os.Stat(arg); err == nil && info.Mode().IsRegular() {
				artifacts = append(artifacts, arg)
				break
			}
		}
	case "vm":
		if c.vm.hosts == "" {
			artifacts = []string{c.vm.local.Kernel, c.vm.local.Initrd}
		}
	}
	for _, path := range artifacts {
		info, err := os.Stat(path)
		if err != nil {
			return fmt.Errorf("engine artifact: %w", err)
		}
		if !info.Mode().IsRegular() {
			return fmt.Errorf("expected regular engine artifact %q", path)
		}
		f, err := os.Open(path)
		if err != nil {
			return fmt.Errorf("engine artifact: %w", err)
		}
		digest := sha256.New()
		_, err = io.Copy(digest, f)
		f.Close()
		if err != nil {
			return fmt.Errorf("read engine artifact: %w", err)
		}
		sum.Write(digest.Sum(nil))
	}
	c.revision = fmt.Sprintf("%x", sum.Sum(nil)[:20])
	c.kube.Revision = c.revision
	return nil
}
