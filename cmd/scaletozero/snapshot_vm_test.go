//go:build vmtest

package main

import (
	"fmt"
	"os"
	"testing"

	"github.com/wals5/scaletozero/internal/testutil/vmnodes"
	"github.com/wals5/scaletozero/internal/vmruntime"
)

// Restore the same pristine VM twice, without sharing traffic, claims or
// working memory. Then move one of the clones with its GET still in flight.
func TestSnapshotCloneAndMigrate(t *testing.T) {
	hosts := vmnodes.Pair(t)
	api := startVMController(t, 2, "--vm-hosts="+hosts.RegistryPath, "--vm-snapshot-dir="+t.TempDir(), "--max-attempts=1", "--max-workers=2", "--idle-timeout=3s")
	api.submit("seed", 202)
	api.waitResult("seed", 1)
	seed := api.onlyVM()
	if seed.Startup != "template" || seed.SnapshotBytes == 0 {
		t.Fatal("no template", seed)
	}
	api.waitZero()
	api.submit("left", 202)
	select {
	case <-api.started:
	case <-api.ctx.Done():
		t.Fatal("missing first clone")
	}
	left := api.onlyVM()
	if left.Startup != "snapshot" || left.SnapshotBytes != seed.SnapshotBytes || left.UID == seed.UID || left.ID == seed.ID {
		t.Fatal(left)
	}
	api.submit("right", 202)
	second := api.waitResult("right", 1)
	clones := api.list()
	if len(clones) != 2 {
		t.Fatal(clones)
	}
	right := clones[0]
	if right.ID == left.ID {
		right = clones[1]
	}
	if second.Worker != right.ID || right.Startup != "snapshot" || right.UID == left.UID || right.UID == seed.UID || len(left.Forwards)+len(right.Forwards) != 0 {
		t.Fatal("reused active identity", second, clones)
	}
	api.request("vms/"+left.ID+"/resize", fmt.Sprintf(`{"uid":%q,"cpus":1,"memory_mib":512}`, left.UID), 200, nil)
	api.assertSize(left, vmruntime.Size{CPUs: 1, MemoryMiB: 512})
	api.assertSize(right, vmruntime.Size{CPUs: 2, MemoryMiB: 512})
	api.request("vms/"+left.ID+"/migrate", fmt.Sprintf(`{"uid":%q,"target":"b"}`, left.UID), 204, nil)
	api.assertSize(left, vmruntime.Size{CPUs: 1, MemoryMiB: 512})
	api.release()
	if j := api.waitResult("left", 1); j.Worker != left.ID || api.reads.Load() != 3 {
		t.Fatal("lost or replayed work", j, api.reads.Load())
	}
	api.waitZero()
	for _, host := range hosts.Nodes {
		if files, err := os.ReadDir(host.Dir); err != nil || len(files) != 0 {
			t.Fatal("snapshot clone sockets retained at zero", files, err)
		}
	}
	t.Logf("two independent clones and a live move from %d-byte snapshot", seed.SnapshotBytes)
}
