// compute_ctl starts one synchronous HTTP engine and gates work on its readiness.
package main

import (
	"flag"
	"io"
	"log"
	"os"
	"os/exec"
	"os/signal"
	"syscall"
	"time"

	"github.com/wals5/scaletozero/internal/protocol"
	"github.com/wals5/scaletozero/internal/supervisor"
)

func main() {
	var cfg supervisor.Config
	flag.StringVar(&cfg.Listen, "listen", "127.0.0.1:0", "worker management address")
	flag.BoolVar(&cfg.Template, "template", false, "wait for the guest agent to assign this worker")
	flag.StringVar(&cfg.ID, "id", "", "unique worker instance ID (required)")
	flag.IntVar(&cfg.Slots, "slots", 1, "maximum simultaneous engine calls")
	flag.StringVar(&cfg.EngineAddr, "engine-addr", "127.0.0.1:0", "engine loopback address exported as STZ_ENGINE_ADDR")
	flag.StringVar(&cfg.ReadyPath, "ready-path", "/ready", "engine readiness GET path")
	flag.StringVar(&cfg.WorkPath, "work-path", "/work", "engine task POST path")
	flag.StringVar(&cfg.DrainPath, "drain-path", "", "optional idempotent engine drain POST path")
	flag.DurationVar(&cfg.ProbeTimeout, "probe-timeout", 2*time.Second, "readiness and drain hook timeout")
	flag.DurationVar(&cfg.WorkTimeout, "work-timeout", 30*time.Minute, "maximum duration of one engine task")
	flag.DurationVar(&cfg.ShutdownTimeout, "shutdown-timeout", 20*time.Second, "runtime grace period for drain and exit")
	watchParent := flag.Bool("watch-parent", false, "drain when the local controller closes stdin")
	flag.Parse()
	cfg.Token = os.Getenv(protocol.TokenEnv)
	signals := make(chan os.Signal, 1)
	signal.Notify(signals, syscall.SIGTERM, syscall.SIGINT)
	if *watchParent {
		go func() { _, _ = io.Copy(io.Discard, os.Stdin); signals <- syscall.SIGTERM }()
	}
	if err := supervisor.Run(cfg, flag.Args(), os.Stdout, signals); err != nil {
		log.Print(err)
		if exit, ok := err.(*exec.ExitError); ok && exit.ExitCode() > 0 {
			os.Exit(exit.ExitCode())
		}
		os.Exit(1)
	}
}
