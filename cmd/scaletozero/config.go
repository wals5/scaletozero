package main

import (
	"errors"
	"flag"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/wals5/scaletozero/internal/kuberuntime"
	"github.com/wals5/scaletozero/internal/localruntime"
	"github.com/wals5/scaletozero/internal/protocol"
	"github.com/wals5/scaletozero/internal/runtime"
	"github.com/wals5/scaletozero/internal/scaling"
	typedcorev1 "k8s.io/client-go/kubernetes/typed/core/v1"
	"k8s.io/client-go/rest"
)

type config struct {
	service                                             serviceFlags
	vmImage                                             string
	engineFiles                                         []string
	forwardStorage                                      bool
	name, adapter, commandRoot, engineVersion, revision string
	adopt, check                                        bool
	vm                                                  vmFlags
	listen, db, runtime, ctl                            string
	workerToken, apiToken                               string
	interval, workTimeout                               time.Duration
	maxAttempts                                         int
	policy                                              scaling.Policy
	kube                                                kuberuntime.Config
	readyPath, workPath, drainPath                      string
	engine                                              []string
}

func parse(args []string) (config, error) {
	var c config
	bin, err := os.Executable()
	if err != nil {
		return c, err
	}
	f := flag.NewFlagSet("scaletozero", flag.ContinueOnError)
	c.vm.bind(f, filepath.Dir(bin))
	c.service.bind(f)
	f.StringVar(&c.vmImage, "vm-image", "", "build local VM guest from a local Linux amd64 Docker image")
	f.DurationVar(&c.policy.StartupTimeout, "startup-timeout", time.Minute, "deadline for a worker to report ready")
	f.StringVar(&c.name, "name", "default", "display name of the pool")
	f.BoolVar(&c.adopt, "adopt-legacy-db", false, "bind a legacy database to its verified original engine")
	f.BoolVar(&c.check, "check-config", false, "validate runtime and engine configuration without starting workers")
	f.StringVar(&c.adapter, "adapter", "http", "engine contract: http (jobs), command (stdin to stdout), or service (HTTP requests)")
	f.Func("engine-file", "additional local engine file to validate and version (repeatable)", func(path string) error {
		if strings.TrimSpace(path) == "" {
			return errors.New("engine file path required")
		}
		c.engineFiles = append(c.engineFiles, path)
		return nil
	})
	f.BoolVar(&c.forwardStorage, "vm-s3", false, "forward the configured S3 environment into an HTTP guest")
	f.StringVar(&c.engineVersion, "engine-revision", "", "additional version for external code, image or dependencies")
	f.StringVar(&c.commandRoot, "command-root", "", "local object directory for command mode (default S3)")
	f.StringVar(&c.kube.WrapperImage, "wrapper-image", "", "Kubernetes init image containing /compute_ctl")
	f.Usage = func() {
		fmt.Fprintln(f.Output(), "Usage: scaletozero --config POOL.yaml [--check-config]\n       scaletozero [flags] -- ENGINE [args...]")
		f.PrintDefaults()
	}
	f.StringVar(&c.listen, "listen", "127.0.0.1:7070", "API address (set STZ_API_TOKEN outside loopback)")
	f.StringVar(&c.db, "db", "controller.db", "persistent job database")
	f.IntVar(&c.maxAttempts, "max-attempts", 3, "attempt limit per job")
	f.IntVar(&c.policy.MaxWorkers, "max-workers", 4, "pool size limit including starting and draining workers")
	f.IntVar(&c.policy.Slots, "slots", 1, "concurrent calls per worker")
	f.DurationVar(&c.policy.IdleTimeout, "idle-timeout", time.Minute, "continuous idle interval before scale-in")
	f.IntVar(&c.policy.WarmWorkers, "vm-warm-pool", 0, "additional ready VMs within max-workers (0 permits scale-to-zero)")
	f.DurationVar(&c.policy.StandbyAfter, "vm-standby-after", 0, "reduce resources after continuous VM inactivity (0 disables)")
	f.DurationVar(&c.interval, "interval", time.Second, "reconciliation interval")
	f.DurationVar(&c.workTimeout, "work-timeout", 30*time.Minute, "maximum duration of an engine request")
	f.StringVar(&c.readyPath, "ready-path", "/ready", "engine readiness endpoint")
	f.StringVar(&c.workPath, "work-path", "/work", "engine task endpoint")
	f.StringVar(&c.drainPath, "drain-path", "", "optional engine drain hook")
	f.StringVar(&c.runtime, "runtime", "local", "local, kubernetes or vm")
	f.StringVar(&c.ctl, "compute-ctl", filepath.Join(filepath.Dir(bin), "compute_ctl"), "local supervisor binary")
	f.StringVar(&c.kube.Namespace, "namespace", "default", "worker namespace")
	f.StringVar(&c.kube.Pool, "pool", "default", "worker pool label")
	f.StringVar(&c.kube.Image, "image", "", "worker container image")
	f.StringVar(&c.kube.TokenSecret, "token-secret", "stz-worker", "worker authentication Secret (key token)")
	f.StringVar(&c.kube.EngineSecret, "engine-secret", "", "Secret to expose to the engine as environment variables")
	f.StringVar(&c.kube.CPU, "cpu", "500m", "CPU per worker Pod")
	f.StringVar(&c.kube.Memory, "memory", "512Mi", "memory per worker Pod")
	if err := f.Parse(args); err != nil {
		return c, err
	}
	c.engine = f.Args()
	if len(c.engine) == 0 || c.engine[0] == "" {
		return c, errors.New("engine command required after --")
	}
	if c.runtime != "local" && c.runtime != "kubernetes" && c.runtime != "vm" {
		return c, errors.New("runtime must be local, kubernetes or vm")
	}
	if err := c.vm.validateOptions(f, c.runtime, c.policy.StandbyAfter); err != nil {
		return c, err
	}
	if err := c.validateEngine(f); err != nil {
		return c, err
	}
	if c.policy.StartupTimeout <= 0 {
		return c, errors.New("startup timeout must be positive")
	}
	if err := c.validateService(f); err != nil {
		return c, err
	}
	if c.interval <= 0 || c.workTimeout <= 0 || c.maxAttempts < 1 || c.db == "" {
		return c, errors.New("provide a database path and positive interval, work timeout and max attempts")
	}
	c.workerToken = os.Getenv(protocol.TokenEnv)
	c.apiToken = os.Getenv("STZ_API_TOKEN")
	if c.workerToken == "" && c.runtime != "kubernetes" {
		c.workerToken = protocol.NewID() + protocol.NewID()
	}
	if c.workerToken == "" || strings.ContainsAny(c.workerToken+c.apiToken, " \t\r\n") {
		return c, errors.New("set STZ_WORKER_TOKEN and use tokens without whitespace")
	}
	if c.apiToken == c.workerToken {
		return c, errors.New("use distinct API and worker tokens")
	}
	host, _, err := net.SplitHostPort(c.listen)
	if err != nil {
		return c, err
	}
	if !net.ParseIP(host).IsLoopback() && c.apiToken == "" {
		return c, errors.New("set STZ_API_TOKEN to listen outside loopback")
	}
	if err := protocol.ValidatePaths(c.readyPath, c.workPath, c.drainPath); err != nil {
		return c, err
	}
	return c, c.policy.Validate()
}

func (c config) workerArgs(listen string) []string {
	args := []string{
		"--listen=" + listen, fmt.Sprintf("--slots=%d", c.policy.Slots), "--work-timeout=" + c.workTimeout.String(),
		"--ready-path=" + c.readyPath, "--work-path=" + c.workPath, "--drain-path=" + c.drainPath,
	}
	if c.adapter == "service" {
		args = append(args, c.service.args()...)
	}
	if c.adapter == "command" {
		args = append(args, "--adapter=command")
		if c.commandRoot != "" {
			args = append(args, "--command-root="+c.commandRoot)
		}
	}
	return append(append(args, "--"), c.engine...)
}

func (c config) provisioner() (runtime.Runtime, error) {
	if c.runtime == "vm" {
		return c.virtualMachines()
	}
	if c.runtime == "local" {
		return localruntime.New(c.ctl, c.workerArgs("127.0.0.1:0"), c.workerToken)
	}
	cfg, err := rest.InClusterConfig()
	if err != nil {
		return nil, err
	}
	cfg.Timeout = 10 * time.Second
	client, err := typedcorev1.NewForConfig(cfg)
	if err != nil {
		return nil, err
	}
	c.kube.Args = c.workerArgs(fmt.Sprintf(":%d", kuberuntime.Port))
	return kuberuntime.New(client, c.kube)
}
