// compute_ctl supervises an HTTP engine or a per-task foreground command.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"io"
	"log"
	"os"
	"os/exec"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/wals5/scaletozero/internal/commandadapter"
	"github.com/wals5/scaletozero/internal/protocol"
	"github.com/wals5/scaletozero/internal/supervisor"
)

const commandChild = "run-command-adapter"

func main() {
	if len(os.Args) > 1 && os.Args[1] == commandChild {
		if err := runChild(os.Args[2:]); err != nil {
			log.Fatal(err)
		}
		return
	}
	var cfg supervisor.Config
	var install string
	flag.Func("install-dir", "copy compute_ctl into an existing directory and exit (standalone --install-dir=DIR)", func(dir string) error {
		if dir == "" || len(os.Args) != 2 || !strings.HasPrefix(os.Args[1], "--install-dir=") {
			return errors.New("--install-dir=DIR must be the only argument")
		}
		install = dir
		return nil
	})
	adapter := flag.String("adapter", "http", "engine adapter (http, command or service)")
	root := flag.String("command-root", "", "local object directory for commands (default: use S3)")
	flag.StringVar(&cfg.Listen, "listen", "127.0.0.1:0", "worker management address")
	flag.BoolVar(&cfg.Template, "template", false, "wait for the guest agent to assign this worker")
	flag.StringVar(&cfg.ID, "id", "", "unique worker instance ID (required)")
	flag.IntVar(&cfg.Slots, "slots", 1, "maximum simultaneous engine calls")
	flag.StringVar(&cfg.EngineAddr, "engine-addr", "127.0.0.1:0", "engine loopback address exported as STZ_ENGINE_ADDR")
	flag.StringVar(&cfg.Probe, "probe", "", "service readiness probe (http, tcp or exec)")
	flag.Func("probe-exec", "exec readiness probe JSON argv", func(value string) error {
		if cfg.ProbeExec != nil || json.Unmarshal([]byte(value), &cfg.ProbeExec) != nil || len(cfg.ProbeExec) == 0 {
			return errors.New("probe-exec must be one nonempty JSON array of strings")
		}
		return nil
	})
	flag.StringVar(&cfg.ReadyPath, "ready-path", "/ready", "engine readiness GET path")
	flag.StringVar(&cfg.WorkPath, "work-path", "/work", "engine task POST path")
	flag.StringVar(&cfg.DrainPath, "drain-path", "", "optional idempotent engine drain POST path")
	flag.DurationVar(&cfg.ProbeTimeout, "probe-timeout", 2*time.Second, "readiness and drain hook timeout")
	flag.DurationVar(&cfg.WorkTimeout, "work-timeout", 30*time.Minute, "maximum duration of one engine task")
	flag.DurationVar(&cfg.ShutdownTimeout, "shutdown-timeout", 20*time.Second, "runtime grace period for drain and exit")
	watchParent := flag.Bool("watch-parent", false, "drain when the local controller closes stdin")
	flag.Parse()
	if install != "" {
		if err := installSelf(install); err != nil {
			log.Fatal(err)
		}
		return
	}
	argv, err := engineCommand(&cfg, *adapter, *root, flag.Args())
	if err != nil {
		log.Fatal(err)
	}
	cfg.Token = os.Getenv(protocol.TokenEnv)
	signals := make(chan os.Signal, 1)
	signal.Notify(signals, syscall.SIGTERM, syscall.SIGINT)
	if *watchParent {
		go func() { _, _ = io.Copy(io.Discard, os.Stdin); signals <- syscall.SIGTERM }()
	}
	if err := supervisor.Run(cfg, argv, os.Stdout, signals); err != nil {
		log.Print(err)
		if exit, ok := err.(*exec.ExitError); ok && exit.ExitCode() > 0 {
			os.Exit(exit.ExitCode())
		}
		os.Exit(1)
	}
}

func engineCommand(cfg *supervisor.Config, adapter, root string, argv []string) ([]string, error) {
	switch adapter {
	case "http", "service":
		cfg.Service = adapter == "service"
		if root != "" {
			return nil, errors.New("--command-root requires --adapter=command")
		}
		return argv, nil
	case "command":
		if cfg.ReadyPath != "/ready" || cfg.WorkPath != "/work" || (cfg.DrainPath != "" && cfg.DrainPath != "/drain") {
			return nil, errors.New("command mode uses /ready, /work and /drain")
		}
		cfg.DrainPath = "/drain"
		cfg.CommandAdapter = true
	default:
		return nil, errors.New("adapter must be http, command or service")
	}
	if len(argv) == 0 {
		return nil, errors.New("provide a foreground command after --")
	}
	if _, err := exec.LookPath(argv[0]); err != nil {
		return nil, err
	}
	self, err := os.Executable()
	if err != nil {
		return nil, err
	}
	return append([]string{self, commandChild, root, cfg.WorkTimeout.String()}, argv...), nil
}

func runChild(args []string) error {
	if len(args) < 3 {
		return errors.New("missing command adapter arguments")
	}
	timeout, err := time.ParseDuration(args[1])
	if err != nil {
		return err
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, os.Interrupt)
	defer stop()
	return commandadapter.Run(ctx, os.Getenv("STZ_ENGINE_ADDR"), args[0], args[2:], timeout)
}
