//go:build vmtest

package main

import (
	"errors"
	"fmt"
	"os"
	"strings"
	"testing"

	"github.com/wals5/scaletozero/internal/testutil/vmnodes"
	"github.com/wals5/scaletozero/internal/vm/node"
	"github.com/wals5/scaletozero/internal/vmruntime"
)

// RSS includes QEMU overhead. Guest free-page reporting can return pages
// even before ballooning, so observe RSS at each stage without prescribing a delta.
func qemuRSSKiB(t *testing.T, pid string) int64 {
	t.Helper()
	data, err := os.ReadFile("/proc/" + pid + "/smaps_rollup")
	if err != nil {
		t.Fatal(err)
	}
	for line := range strings.SplitSeq(string(data), "\n") {
		var kib int64
		if _, err := fmt.Sscanf(line, "Rss: %d kB", &kib); err == nil && kib > 0 {
			return kib
		}
	}
	t.Fatalf("missing RSS for QEMU %s", pid)
	return 0
}

func TestVMReclaimAndReservation(t *testing.T) {
	qemu := os.Getenv("STZ_TEST_QEMU")
	vmnodes.RecordQEMUPIDs(t)
	pair := vmnodes.PairWithInitrdAndCapacity(t, "../../bin/vm/pressure.cpio.gz", 2, 512)
	t.Setenv("STZ_TEST_QEMU", qemu) // Only record node QEMUs, excluding the gateway.
	s := newLoadService(t)
	api := &vmController{t: t}
	api.start("/engine", "STZ_LOAD_URL", "--vm-hosts="+pair.RegistryPath, "--max-workers=1", "--max-attempts=1",
		"--interval=600ms", "--vm-auto-resize", "--vm-pressure-interval=800ms", "--vm-scale-down-after=4s", "--vm-resize-cooldown=1600ms",
		"--vm-min-cpus=2", "--vm-min-memory-mib=480")

	checkBudget := func(reserved int) {
		t.Helper()
		c, err := pair.Hosts["a"].(node.Reporter).Capacity(api.ctx)
		if err != nil || c.ReservedCPUs != 2*reserved || c.ReservedMiB != int64(512*reserved) || c.Slots(2, 512) != int64(1-reserved) {
			t.Fatalf("want %d reserved VM, got %+v: %v", reserved, c, err)
		}
		t.Logf("node reserved %d CPUs / %d MiB, free slots %d", c.ReservedCPUs, c.ReservedMiB, c.Slots(2, 512))
	}
	api.submit("load", 202)
	job := api.running("load")
	vm := api.onlyVM()
	s.drive(job.Attempt, 0, 244)
	pid := vmnodes.ReadPID(t, pair.Nodes["a"].Dir)
	sample := func(label string, memory int64) {
		t.Helper()
		api.assertSize(vm, vmruntime.Size{CPUs: 2, MemoryMiB: memory})
		t.Logf("%s: guest %d MiB, QEMU RSS %d KiB", label, memory, qemuRSSKiB(t, pid))
		checkBudget(1)
	}
	sample("244 MiB touched", 512)
	s.drive(job.Attempt, 0, 0)
	sample("workload unmapped", 512)
	p := api.pressure(vm, func(p vmruntime.PressureStatus) bool { return p.MemoryMiB == 480 })
	if p.Changes != 1 || p.LastAction != "reduce_memory" {
		t.Fatal(p)
	}
	sample("ballooned during same job", 480)
	s.finish(api, job)
	api.waitZero()
	if _, err := os.Stat("/proc/" + pid); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("QEMU %s still present after zero: %v", pid, err)
	}
	checkBudget(0)

	// Prove the slot is usable by a new full-size guest on the same daemon.
	api.submit("reuse", 202)
	next := api.running("reuse")
	s.drive(next.Attempt, 0, 0)
	replacement := api.onlyVM()
	if replacement.Host != "a" || replacement.UID == vm.UID {
		t.Fatal(replacement)
	}
	api.assertSize(replacement, vmruntime.Size{CPUs: 2, MemoryMiB: 512})
	checkBudget(1)
	s.finish(api, next)
	api.waitZero()
	checkBudget(0)
}
