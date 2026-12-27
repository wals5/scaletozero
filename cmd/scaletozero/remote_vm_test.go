//go:build vmtest

package main

import (
	"encoding/json"
	"fmt"
	"maps"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/wals5/scaletozero/internal/jobs"
	"github.com/wals5/scaletozero/internal/pool"
	"github.com/wals5/scaletozero/internal/testutil/vmnodes"
	"github.com/wals5/scaletozero/internal/vmruntime"
)

func updateRegistry(t *testing.T, path string, change func(*hostRegistry)) {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var f hostRegistry
	if err := json.Unmarshal(b, &f); err != nil {
		t.Fatal(err)
	}
	change(&f)
	b, err = json.Marshal(f)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, b, 0600); err != nil {
		t.Fatal(err)
	}
}

func (a *vmController) holdFirstJob() (vmruntime.Info, jobs.Job) {
	a.t.Helper()
	a.submit("held", 202)
	select {
	case <-a.started:
	case <-a.ctx.Done():
		a.t.Fatal("guest never read the object")
	}
	vm := a.onlyVM()
	job := a.submit("held", 200)
	if job.Worker != vm.ID || job.Attempts != 1 || job.State != jobs.Running || vm.Host != "a" {
		a.t.Fatal(job, vm)
	}
	return vm, job
}

// Keep a real request in flight and a second slot free. Holding a connection
// before the destination handshake makes the admission check deterministic.
func TestVMControllerMigration(t *testing.T) {
	registry := vmnodes.Start(t)
	unavailable, err := net.ListenTCP("tcp4", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	defer unavailable.Close()
	updateRegistry(t, registry, func(f *hostRegistry) { f.Nodes["down"] = "https://" + unavailable.Addr().String() })
	api := startVMController(t, 1, "--vm-ports=8080", "--vm-hosts="+registry, "--max-workers=1", "--slots=2")
	vm, first := api.holdFirstJob()
	base := "vms/" + vm.ID
	move := func(target string) string { return fmt.Sprintf(`{"uid":%q,"target":%q}`, vm.UID, target) }
	shrink := fmt.Sprintf(`{"uid":%q,"cpus":1,"memory_mib":384}`, vm.UID)
	api.request(base+"/resize", shrink, 409, nil)
	api.request(base+"/migrate", move("unknown"), 400, nil)
	failed := make(chan error, 1)
	go func() { failed <- api.call(base+"/migrate", move("down"), 502, nil) }()
	unavailable.SetDeadline(time.Now().Add(10 * time.Second))
	conn, err := unavailable.Accept()
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if op := api.onlyVM().Operation; op != "migrate" {
		t.Fatalf("unexpected operation %q", op)
	}
	api.request(base+"/migrate", move("b"), 409, nil)
	api.request(base+"/resize", shrink, 409, nil)
	api.submit("next", 202)
	for {
		var view pool.Snapshot
		api.request("pool", "", 200, &view)
		if view.Ready == 0 && view.Workers == 1 && view.Running == 1 && view.Queued == 1 {
			break
		}
		if j := api.submit("next", 200); j.Attempts != 0 {
			t.Fatal("worker accepted work during migration", j)
		}
		time.Sleep(30 * time.Millisecond)
	}
	conn.Close()
	if err := <-failed; err != nil {
		t.Fatal(err)
	}
	if got := api.onlyVM(); got.Host != "a" || got.UID != vm.UID || got.Operation != "" {
		t.Fatal(got)
	}
	if j := api.waitResult("next", 1); j.Worker != vm.ID {
		t.Fatal(j)
	}

	api.request(base+"/migrate", move("b"), 204, nil)
	if got := api.onlyVM(); got.Host != "b" || got.UID != vm.UID || got.ID != vm.ID || got.Exited || !maps.Equal(got.Forwards, vm.Forwards) {
		t.Fatal(got)
	}
	if j := api.submit("held", 200); j != first {
		t.Fatalf("active claim changed during move: %+v", j)
	}
	api.submit("after", 202)
	if j := api.waitResult("after", 1); j.Worker != vm.ID {
		t.Fatal(j)
	}
	api.release()
	if got := api.waitResult("held", 1); got.Attempt != first.Attempt || got.Worker != first.Worker || api.reads.Load() != 3 {
		t.Fatalf("request replayed: %+v, GETs %d", got, api.reads.Load())
	}
	api.waitZero()
	checkForwardClosed(t, vm)
}

// An unplanned loss must use a new attempt and release the entire old
// gateway. It cannot keep TCP state like a planned live move.
func TestVMControllerNodeLoss(t *testing.T) {
	cluster := vmnodes.Pair(t)
	updateRegistry(t, cluster.RegistryPath, func(f *hostRegistry) { f.Fallbacks = []string{"b"} })
	api := startVMController(t, 1, "--vm-ports=8080", "--vm-hosts="+cluster.RegistryPath, "--max-workers=1")
	old, claim := api.holdFirstJob()
	cluster.Nodes["a"].Stop()
	got := api.waitResult("held", 2)
	vm := api.onlyVM()
	if vm.Host != "b" || vm.UID == old.UID || vm.ID == old.ID || got.Worker != vm.ID || got.Attempt == claim.Attempt || api.reads.Load() != 2 {
		t.Fatalf("incorrect recovery: %+v %+v", vm, got)
	}
	checkForwardClosed(t, old)
	api.request("vms/"+old.ID+"/migrate", fmt.Sprintf(`{"uid":%q,"target":"b"}`, old.UID), 404, nil)
	api.waitZero()
	checkForwardClosed(t, vm)
}

func (a *vmController) assertSize(vm vmruntime.Info, want vmruntime.Size) {
	a.t.Helper()
	var got vmruntime.Resources
	a.request("vms/"+vm.ID+"/resources?uid="+vm.UID, "", 200, &got)
	if got.Size != want {
		a.t.Fatalf("want %+v, measured %+v", want, got)
	}
}

func (a *vmController) waitStandby() vmruntime.Info {
	a.t.Helper()
	for {
		state := a.onlyVM()
		if state.Standby && state.Operation == "" {
			return state
		}
		time.Sleep(50 * time.Millisecond)
	}
}

func TestVMStandbyMigrationAndRestore(t *testing.T) {
	api := startVMController(t, 2, "--vm-hosts="+vmnodes.Start(t), "--max-workers=1", "--idle-timeout=5s",
		"--vm-standby-after=500ms", "--vm-idle-cpus=1", "--vm-idle-memory-mib=384")
	api.submit("first", 202)
	first := api.waitResult("first", 1)
	vm := api.onlyVM()
	if first.Worker != vm.ID || vm.Host != "a" {
		t.Fatal(first, vm)
	}
	if state := api.waitStandby(); state.UID != vm.UID {
		t.Fatal(state)
	}
	reduced := vmruntime.Size{CPUs: 1, MemoryMiB: 384}
	api.assertSize(vm, reduced)
	api.request("vms/"+vm.ID+"/migrate", fmt.Sprintf(`{"uid":%q,"target":"b"}`, vm.UID), 204, nil)
	if state := api.onlyVM(); !state.Standby || state.UID != vm.UID || state.Host != "b" {
		t.Fatal(state)
	}
	api.assertSize(vm, reduced)
	api.submit("again", 202)
	select {
	case <-api.started:
	case <-api.ctx.Done():
		t.Fatal("standby worker did not resume")
	}
	// Work is still blocked on its GET. Check actual resources and observe
	// enough full reconciliation cycles to cover another reclaim interval.
	full := vmruntime.Size{CPUs: 2, MemoryMiB: 512}
	api.assertSize(vm, full)
	until := time.Now().Add(800 * time.Millisecond)
	for {
		var view pool.Snapshot
		api.request("pool", "", 200, &view)
		if state := api.onlyVM(); state.Standby || state.Operation != "" || state.UID != vm.UID {
			t.Fatal(state)
		}
		if view.ObservedAt.After(until) {
			if view.Running != 1 || view.Ready != 1 || view.Standby != 0 {
				t.Fatal(view)
			}
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	api.assertSize(vm, full)
	api.release()
	if j := api.waitResult("again", 1); j.Worker != vm.ID {
		t.Fatal(j)
	}
	api.waitZero()
}

// Remove only the monitor path of the disposable guest. The worker is healthy
// and the engine and control connection are still reachable. The pool must
// drain the undersized VM and replace it before spending any job attempt.
func TestVMStandbyRestoreFailure(t *testing.T) {
	cluster := vmnodes.Pair(t)
	api := startVMController(t, 2, "--vm-hosts="+cluster.RegistryPath, "--max-workers=1", "--max-attempts=1",
		"--idle-timeout=4s", "--vm-standby-after=400ms", "--vm-idle-memory-mib=384")
	api.submit("warm", 202)
	api.waitResult("warm", 1)
	old := api.waitStandby()
	paths, err := filepath.Glob(filepath.Join(cluster.Nodes["a"].Dir, "stz-vm-*", "qmp"))
	if err != nil || len(paths) != 1 {
		t.Fatal(paths, err)
	}
	if err := os.Rename(paths[0], paths[0]+".unavailable"); err != nil {
		t.Fatal(err)
	}
	api.submit("replacement", 202)
	select {
	case <-api.started:
	case <-api.ctx.Done():
		t.Fatal("no replacement was admitted")
	}
	now := api.onlyVM()
	if now.UID == old.UID || now.ID == old.ID || now.Standby {
		t.Fatal("admission on undersized worker", now)
	}
	if _, err := os.Stat(paths[0] + ".unavailable"); !os.IsNotExist(err) {
		t.Fatal("retired worker kept its monitor socket", err)
	}
	api.release()
	if got := api.waitResult("replacement", 1); got.Worker != now.ID {
		t.Fatal(got)
	}
	api.waitZero()
}

func TestRemotePreflight(t *testing.T) {
	hosts := vmnodes.Pair(t)
	t.Setenv("STZ_API_TOKEN", "")
	t.Setenv("STZ_WORKER_TOKEN", "")
	c, err := parse([]string{"--db=" + t.TempDir() + "/q.db", "--runtime=vm", "--engine-revision=vmtest", "--check-config", "--vm-hosts=" + hosts.RegistryPath, "--", "/engine"})
	if err != nil {
		t.Fatal(err)
	}
	if err = check(c); err != nil {
		t.Fatal(err)
	}
	hosts.Nodes["a"].Stop()
	if err = check(c); err == nil {
		t.Fatal("preflight missed an offline VM host")
	}
}
