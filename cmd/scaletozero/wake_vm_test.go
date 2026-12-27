//go:build vmtest

package main

import (
	"fmt"
	"os"
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/wals5/scaletozero/internal/jobs"
	"github.com/wals5/scaletozero/internal/pool"
	"github.com/wals5/scaletozero/internal/vmruntime"
)

// Begin at POST /jobs. The store records the first engine GET synchronously,
// then we poll for the committed result. Neither endpoint includes teardown.
func (a *vmController) measureWake(id, startup string) (vmruntime.Info, time.Duration, time.Duration) {
	a.t.Helper()
	start := time.Now()
	a.submit(id, 202)
	var read time.Time
	select {
	case read = <-a.readAt:
	case <-time.After(90 * time.Second):
		var j jobs.Job
		a.request("jobs/"+id, "", 200, &j)
		a.t.Fatalf("no engine GET for %+v, VMs %+v", j, a.list())
	case <-a.ctx.Done():
		a.t.Fatal(a.ctx.Err())
	}
	job := a.pollResult(id, 1, time.Millisecond)
	elapsed := time.Since(start)
	vm := a.onlyVM()
	if vm.Startup != startup || vm.ID != job.Worker || vm.UID == "" || vm.Exited || read.Before(start) {
		a.t.Fatalf("expected %s for %+v, got %+v, GET at %v", startup, job, vm, read.Sub(start))
	}
	timing := vm.Timing
	restore := timing.Restore
	if timing.GatewayUS <= 0 || timing.LaunchUS <= 0 ||
		timing.FirstDispatchUS < timing.GatewayUS+timing.LaunchUS ||
		timing.FirstDispatchUS > read.Sub(start).Microseconds() {
		a.t.Fatalf("invalid launch/dispatch timing: %+v", timing)
	}
	if (startup == "template") != (timing.CaptureUS > 0 && timing.BootReadyUS > 0) ||
		(startup == "snapshot") != (restore.TotalUS > 0) ||
		restore.TotalUS != restore.IncomingUS+restore.LoadUS+restore.ResumeUS {
		a.t.Fatalf("wrong phase for %s: %+v", startup, timing)
	}
	if startup != "cold" {
		sum := timing.GatewayUS + timing.LaunchUS + timing.BootReadyUS + timing.CaptureUS +
			restore.TotalUS + timing.ActivateUS + timing.ReadyCheckUS + timing.CapacityUS
		if timing.PreparedUS < sum || timing.FirstDispatchUS < timing.PreparedUS ||
			timing.ReadyCheckUS <= 0 || timing.ActivateUS <= 0 || timing.CapacityUS <= 0 {
			a.t.Fatalf("dispatch before verified activation: %+v", timing)
		}
	}
	a.t.Logf("startup=%s timing_us=%+v", startup, timing)
	// Both compute_ctl and the guest resource agent must accept the new ID.
	a.assertSize(vm, vmruntime.Size{CPUs: 2, MemoryMiB: 512})
	return vm, read.Sub(start), elapsed
}

func medianMS(values []time.Duration) float64 {
	slices.Sort(values)
	return float64(values[(len(values)-1)/2]+values[len(values)/2]) / (2 * float64(time.Millisecond))
}

func TestVMWakeLatency(t *testing.T) {
	trials := 1
	if raw := os.Getenv("STZ_WAKE_TRIALS"); raw != "" {
		n, err := strconv.Atoi(raw)
		if err != nil || n < 1 {
			t.Fatalf("STZ_WAKE_TRIALS must be a positive integer, got %q", raw)
		}
		trials = n
	}
	for _, mode := range []string{"cold", "snapshot"} {
		t.Run(mode, func(t *testing.T) {
			// Both groups boot once and drain before sampling. Building the
			// template or filling the host page cache is outside the comparison.
			flags := []string{"--interval=1s", "--max-workers=1", "--max-attempts=1"}
			first := "cold"
			if mode == "snapshot" {
				flags = append(flags, "--vm-snapshot-dir="+t.TempDir())
				first = "template"
			}
			api := &vmController{
				t: t, readAt: make(chan time.Time, 1),
				timeout: 120*time.Second + time.Duration(trials)*30*time.Second,
			}
			api.startWithStore(0, flags...)
			vm, firstRead, firstDone := api.measureWake("prime", first)
			t.Logf("setup startup=%s submit_to_get_ms=%.2f submit_to_success_ms=%.2f", first, float64(firstRead)/float64(time.Millisecond), float64(firstDone)/float64(time.Millisecond))
			imageBytes := vm.SnapshotBytes
			if (mode == "snapshot") != (imageBytes > 0) {
				t.Fatalf("unexpected template size for %s: %d bytes", mode, imageBytes)
			}
			ids, uids := map[string]bool{vm.ID: true}, map[string]bool{vm.UID: true}
			api.waitZero()
			var reads, completions []time.Duration
			for i := 1; i <= trials; i++ {
				vm, get, done := api.measureWake(fmt.Sprintf("wake-%d", i), mode)
				if ids[vm.ID] || uids[vm.UID] {
					t.Fatalf("reused worker identity: %+v", vm)
				}
				if vm.SnapshotBytes != imageBytes {
					t.Fatalf("changed template size: got %d, want %d", vm.SnapshotBytes, imageBytes)
				}
				ids[vm.ID], uids[vm.UID] = true, true
				api.waitZero()
				reads, completions = append(reads, get), append(completions, done)
				t.Logf("startup=%s trial=%d submit_to_get_ms=%.2f submit_to_success_ms=%.2f",
					mode, i, float64(get)/float64(time.Millisecond), float64(done)/float64(time.Millisecond))
			}
			writes := 0
			api.uploads.Range(func(_, _ any) bool { writes++; return true })
			if got := int(api.reads.Load()); got != trials+1 || writes != trials+1 {
				t.Fatalf("expected one GET and PUT per job including prime, got %d GETs and %d PUTs", got, writes)
			}
			t.Logf("startup=%s n=%d snapshot_bytes=%d median_submit_to_get_ms=%.2f median_submit_to_success_ms=%.2f",
				mode, trials, imageBytes, medianMS(reads), medianMS(completions))
		})
	}
}

func TestVMWarmPool(t *testing.T) {
	api := &vmController{t: t, readAt: make(chan time.Time, 1)}
	api.startWithStore(1, "--vm-ports=8080", "--vm-warm-pool=1", "--max-workers=2", "--slots=1", "--interval=1m", "--idle-timeout=1s")
	waitReady := func(workers, running int, after time.Time) time.Time {
		t.Helper()
		for until := time.Now().Add(40 * time.Second); ; {
			var view pool.Snapshot
			api.request("pool", "", 200, &view)
			if view.Workers == workers && view.Ready == workers && view.Target == workers &&
				view.Queued == 0 && view.Running == running && view.Draining == 0 && !view.ObservedAt.Before(after) {
				return view.ObservedAt
			}
			if time.Now().After(until) {
				t.Fatalf("expected %d ready workers and %d running jobs before next tick, got %+v", workers, running, view)
			}
			time.Sleep(25 * time.Millisecond)
		}
	}
	readyAt := waitReady(1, 0, time.Time{})
	first := api.onlyVM()
	// Let the initial idle deadline pass so it cannot trigger dispatch.
	waitReady(1, 0, readyAt.Add(time.Second))
	if api.reads.Load() != 0 || api.onlyVM().UID != first.UID {
		t.Fatal("warming the pool read an input or replaced the idle worker")
	}
	submitted := time.Now()
	api.submit("held", 202)
	select {
	case read := <-api.readAt:
		t.Logf("warm submit_to_get_ms=%.2f", float64(read.Sub(submitted))/float64(time.Millisecond))
	case <-time.After(15 * time.Second):
		t.Fatal("submission did not wake the warm worker before the next tick")
	case <-api.ctx.Done():
		t.Fatal("warm worker never accepted the job")
	}
	waitReady(2, 1, submitted)
	var held jobs.Job
	api.request("jobs/held", "", 200, &held)
	both := api.list()
	if held.State != jobs.Running || held.Worker != first.ID || len(both) != 2 || both[0].UID == both[1].UID ||
		(both[0].UID != first.UID && both[1].UID != first.UID) {
		t.Fatalf("expected the original warm worker plus a replacement, got %+v %+v", held, both)
	}
	api.release()
	if j := api.waitResult("held", 1); j.Attempt != held.Attempt || j.Worker != first.ID || api.reads.Load() != 1 {
		t.Fatal("warm job replayed", j)
	}
	waitReady(1, 0, submitted)
	remaining := api.onlyVM()
	if remaining.UID == both[0].UID {
		checkForwardClosed(t, both[1])
	} else if remaining.UID == both[1].UID {
		checkForwardClosed(t, both[0])
	} else {
		t.Fatal("unexpected worker after scale-in", remaining)
	}
}

func TestSnapshotStatusAtZero(t *testing.T) {
	api := startVMController(t, 0, "--vm-snapshot-dir="+t.TempDir(), "--max-workers=1")
	var state vmruntime.TemplateStatus
	api.request("template", "", 200, &state)
	if state.State != "empty" {
		t.Fatal(state)
	}
	api.submit("prime", 202)
	api.waitResult("prime", 1)
	first := api.onlyVM()
	api.waitZero()
	api.request("template", "", 200, &state)
	if state.State != "ready" || state.Bytes == 0 || state.Bytes != first.SnapshotBytes {
		t.Fatal(state, first)
	}
}
