// stz manages one pool in the current directory or connects to STZ_URL.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/spf13/pflag"
	"github.com/wals5/scaletozero/internal/protocol"
)

const usage = `stz — run stateless compute on demand

  stz demo                                Run two jobs across scale-to-zero
  stz doctor [-f pool.yaml]               Validate a pool before starting it
  stz up [-f pool.yaml] [--foreground]    Start a controller
  stz down                                Stop the managed controller here
  stz image build --image REF --output FILE.cpio.gz

  stz status                              Inspect current capacity and blockers
  stz submit inputs/file [--id ID] [--wait]
  stz wait --zero [--timeout 5m]          Wait for all workers to exit
  stz confirm-idle WORKER --verified      Confirm unknown activity after checking the engine
  stz jobs [--after ID] [--limit N]       List jobs in ID order
  stz job ID                              Inspect one job
  stz wait ID [--timeout 5m]              Wait for success or a terminal error
  stz cancel ID                           Cancel a queued job
  stz retry ID [--id NEW] [--wait]        Retry a failed or canceled job
  stz events [--limit N]                  Recent job transitions, newest first
  stz logs [ID]                           Local controller log or one job's history

Use --json on API commands. STZ_URL overrides local discovery.
Local state lives in .stz/ or STZ_HOME. Use the same directory for up and down.`

func main() {
	if err := run(os.Args[1:]); err != nil && !errors.Is(err, flag.ErrHelp) && !errors.Is(err, pflag.ErrHelp) {
		fmt.Fprintln(os.Stderr, "stz:", err)
		os.Exit(1)
	}
}
func run(args []string) error {
	if len(args) == 0 {
		return errors.New(usage)
	}
	verb, args := args[0], args[1:]
	switch verb {
	case "help", "-h", "--help":
		fmt.Println(usage)
		return nil
	case "image":
		if len(args) == 0 || args[0] != "build" {
			return errors.New("usage: stz image build --image REF --output FILE.cpio.gz")
		}
		return buildImage(args[1:])
	case "up", "doctor", "down", "demo":
		return manage(verb, args)
	case "confirm-idle", "job", "jobs", "logs", "events", "submit", "retry", "cancel", "wait", "status":
	default:
		return fmt.Errorf("unknown command %q. See stz help", verb)
	}
	var jsonMode, wait, zero, verified bool
	var id, after string
	var limit int
	var timeout time.Duration
	f := pflag.NewFlagSet("stz "+verb, pflag.ContinueOnError)
	if verb == "wait" {
		f.BoolVar(&zero, "zero", false, "wait for zero workers")
	}
	if verb == "confirm-idle" {
		f.BoolVar(&verified, "verified", false, "I verified that the worker has finished all execution")
	}
	f.BoolVar(&jsonMode, "json", false, "print JSON")
	if verb == "submit" || verb == "retry" {
		f.BoolVar(&wait, "wait", false, "wait until the job completes")
		f.StringVar(&id, "id", "", "new job ID (default generated)")
	}
	if verb == "wait" || verb == "submit" || verb == "retry" {
		f.DurationVar(&timeout, "timeout", 30*time.Minute, "maximum wait time")
	}
	if verb == "jobs" {
		f.StringVar(&after, "after", "", "start after this job ID")
	}
	if verb == "jobs" || verb == "events" || verb == "logs" {
		f.IntVar(&limit, "limit", 50, "number of records (1..500)")
	}
	if err := f.Parse(args); err != nil {
		return err
	}
	localLog := verb == "logs" && f.NArg() == 0
	switch {
	case zero:
		if f.NArg() != 0 {
			return errors.New("wait --zero takes no job ID")
		}
	case verb == "confirm-idle":
		if f.NArg() != 1 || !protocol.ValidID(f.Arg(0)) || !verified {
			return errors.New("verify that the engine has no work left, then run stz confirm-idle WORKER --verified")
		}
	case localLog:
		if jsonMode || f.Changed("limit") {
			return errors.New("use stz logs ID for job history with --json or --limit")
		}
		return printLog()
	case verb == "jobs" || verb == "status" || verb == "events":
		if f.NArg() != 0 {
			return fmt.Errorf("stz %s takes no positional arguments", verb)
		}
	case verb == "submit":
		if f.NArg() != 1 || !protocol.ValidInput(f.Arg(0)) {
			return errors.New("expected a relative key, e.g. stz submit inputs/data.csv")
		}
	default:
		if f.NArg() != 1 || !protocol.ValidID(f.Arg(0)) {
			return fmt.Errorf("expected stz %s JOB_ID", verb)
		}
	}
	if f.Changed("timeout") && (timeout <= 0 || verb != "wait" && !wait) {
		return errors.New("--timeout must be positive and requires wait or --wait")
	}
	if id != "" && !protocol.ValidID(id) {
		return errors.New("invalid job ID")
	}
	if after != "" && !protocol.ValidID(after) {
		return errors.New("invalid --after ID")
	}
	if f.Changed("limit") && (limit < 1 || limit > 500) {
		return errors.New("--limit must be 1..500")
	}
	address, err := discover()
	if err != nil {
		return err
	}
	client := newClient(strings.TrimRight(address, "/"), jsonMode)
	switch verb {
	case "confirm-idle":
		if _, err := client.request(context.Background(), "POST", "/workers/"+f.Arg(0)+"/confirm-idle", nil, nil); err != nil {
			return err
		}
		if jsonMode {
			return emit(map[string]string{"confirmed": f.Arg(0)})
		}
		fmt.Println("Idle confirmed for", f.Arg(0))
		return nil
	case "status":
		return client.status()
	case "events", "logs":
		return client.history(f.Arg(0), limit)
	case "jobs":
		return client.list(after, limit)
	case "submit", "retry":
		if id == "" {
			id = protocol.NewID()
		}
		return client.submit(verb, f.Arg(0), id, wait, timeout)
	case "wait":
		if zero {
			return client.waitZero(timeout)
		}
		return client.wait(f.Arg(0), timeout)
	default:
		return client.job(verb, f.Arg(0))
	}
}
