//go:build vmtest

package main

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/wals5/scaletozero/internal/jobs"
	"github.com/wals5/scaletozero/internal/protocol"
	"github.com/wals5/scaletozero/internal/testutil/vmnodes"
	"github.com/wals5/scaletozero/internal/vmruntime"
)

type loadTarget struct {
	CPU       int  `json:"cpu"`
	MemoryMiB int  `json:"memory_mib"`
	Done      bool `json:"done"`
}

// Commands go only to the test engine. The controller has no access to load
// targets. Its only evidence is Linux counters, QMP and supervisor activity.
type loadService struct {
	t        *testing.T
	mu       sync.Mutex
	target   loadTarget
	last     string
	finished map[string]bool
	uploads  map[string]string
}

func newLoadService(t *testing.T) *loadService {
	t.Helper()
	s := &loadService{t: t, target: loadTarget{MemoryMiB: 244}, finished: map[string]bool{}, uploads: map[string]string{}}
	service := httptest.NewServer(s)
	t.Cleanup(service.Close)
	t.Setenv("STZ_LOAD_URL", strings.Replace(service.URL, "127.0.0.1", "10.0.2.2", 1))
	return s
}

func (s *loadService) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	defer s.mu.Unlock()
	switch {
	case r.Method == "GET" && r.URL.Path == "/load":
		q := r.URL.Query()
		s.last = fmt.Sprintf("%s/%s/%s", q.Get("attempt"), q.Get("cpu"), q.Get("memory_mib"))
		next := s.target
		next.Done = s.finished[q.Get("attempt")]
		json.NewEncoder(w).Encode(next)
	case r.Method == "PUT" && strings.HasPrefix(r.URL.Path, "/results/"):
		body, err := io.ReadAll(r.Body)
		key := strings.TrimPrefix(r.URL.Path, "/")
		if _, ok := s.uploads[key]; err != nil || ok || r.Header.Get("If-None-Match") != "*" {
			s.t.Errorf("unexpected PUT %s: %v", key, err)
		}
		s.uploads[key] = string(body)
	default:
		http.NotFound(w, r)
	}
}

func (s *loadService) drive(attempt string, cpu, mem int) {
	s.t.Helper()
	s.mu.Lock()
	s.target = loadTarget{CPU: cpu, MemoryMiB: mem}
	s.mu.Unlock()
	want := fmt.Sprintf("%s/%d/%d", attempt, cpu, mem)
	for until := time.Now().Add(15 * time.Second); ; {
		s.mu.Lock()
		last := s.last
		s.mu.Unlock()
		if last == want {
			return
		}
		if time.Now().After(until) {
			s.t.Fatalf("engine load = %q, want %q", last, want)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

func (s *loadService) finish(api *vmController, j jobs.Job) {
	s.t.Helper()
	s.mu.Lock()
	s.finished[j.Attempt] = true
	s.mu.Unlock()
	for {
		var got jobs.Job
		api.request("jobs/"+j.ID, "", 200, &got)
		if got.Attempts != 1 || got.Attempt != j.Attempt || got.Worker != j.Worker || got.State == jobs.Failed {
			s.t.Fatal("lost active claim", got)
		}
		if got.State == jobs.Succeeded {
			key := protocol.OutputKey(j.ID, j.Attempt)
			s.mu.Lock()
			body := s.uploads[key]
			s.mu.Unlock()
			if got.Result == nil || got.Result.Output != key || got.Result.Bytes != 25 || body != j.Attempt+"\n" {
				s.t.Fatal(got, body)
			}
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
}

func (a *vmController) running(id string) jobs.Job {
	a.t.Helper()
	for {
		var j jobs.Job
		a.request("jobs/"+id, "", 200, &j)
		if j.State == jobs.Running && j.Attempts == 1 {
			return j
		}
		if j.State != jobs.Queued || j.Attempts > 0 {
			a.t.Fatal(j)
		}
		time.Sleep(100 * time.Millisecond)
	}
}

func (a *vmController) pressure(vm vmruntime.Info, ready func(vmruntime.PressureStatus) bool) vmruntime.PressureStatus {
	a.t.Helper()
	for until := time.Now().Add(40 * time.Second); ; {
		got := a.onlyVM()
		p := got.Pressure
		if got.UID != vm.UID || p == nil || p.OOMKills != 0 {
			a.t.Fatalf("unexpected VM or OOM: %+v %+v", got, p)
		}
		if p.State == "watching" && ready(*p) {
			a.t.Logf("active size %d CPU / %d MiB, busy %d%%, available %d MiB, changes %d, last %s", p.CPUs, p.MemoryMiB, p.CPUPercent, p.AvailableMiB, p.Changes, p.LastAction)
			return *p
		}
		if time.Now().After(until) {
			a.t.Fatalf("pressure target not reached: %+v", p)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

func TestActivePressure(t *testing.T) {
	s := newLoadService(t)
	pair := vmnodes.PairWithInitrd(t, "../../bin/vm/pressure.cpio.gz")
	api := &vmController{t: t}
	api.start("/engine", "STZ_LOAD_URL", "--vm-hosts="+pair.RegistryPath, "--max-workers=1", "--max-attempts=1",
		"--interval=600ms", "--vm-auto-resize", "--vm-pressure-interval=400ms", "--vm-scale-down-after=2400ms", "--vm-resize-cooldown=1600ms",
		"--vm-min-memory-mib=448", "--vm-standby-after=1s", "--vm-idle-memory-mib=384", "--idle-timeout=5s")
	api.submit("load", 202)
	job := api.running("load")
	vm := api.onlyVM()
	s.drive(job.Attempt, 0, 244)
	// A low CPU ratio alone cannot authorize memory removal.
	first := api.pressure(vm, func(p vmruntime.PressureStatus) bool { return p.CPUs == 1 && p.AvailableMiB < 220 })
	if first.Changes != 1 || first.MemoryMiB != 512 || first.LastAction != "reduce_cpu" {
		t.Fatal(first)
	}
	api.request("vms/"+vm.ID+"/resize", fmt.Sprintf(`{"uid":%q,"cpus":1,"memory_mib":448}`, vm.UID), 409, nil)

	// Saturate the single online CPU and require actual hotplug.
	s.drive(job.Attempt, 2, 244)
	high := api.pressure(vm, func(p vmruntime.PressureStatus) bool { return p.CPUs == 2 && p.CPUPercent >= 80 })
	if high.Changes != 2 || high.LastAction != "grow_cpu" || high.MemoryMiB != 512 {
		t.Fatal(high)
	}
	s.drive(job.Attempt, 0, 0)
	low := api.pressure(vm, func(p vmruntime.PressureStatus) bool { return p.CPUs == 1 && p.MemoryMiB == 448 })
	if low.Changes != 5 || low.Failures != 0 {
		t.Fatal(low)
	}

	// Preserve the reduced guest, its session and current attempt across a move.
	api.request("vms/"+vm.ID+"/migrate", fmt.Sprintf(`{"uid":%q,"target":"b"}`, vm.UID), 204, nil)
	if now := api.onlyVM(); now.Host != "b" || now.UID != vm.UID {
		t.Fatal(now)
	}
	api.assertSize(vm, low.Size)
	s.drive(job.Attempt, 0, 284)
	grown := api.pressure(vm, func(p vmruntime.PressureStatus) bool { return p.MemoryMiB == 512 })
	// Touching 284 MiB can also saturate the remaining CPU under TCG.
	// Allow exactly one change per resource that actually grew.
	if grown.Changes != low.Changes+1+uint64(grown.CPUs-low.CPUs) || grown.LastAction != "grow_memory" || grown.Failures != 0 || grown.OOMKills != 0 {
		t.Fatal(grown)
	}
	// With high memory use, even a whole low CPU window cannot shrink RAM.
	steady := api.pressure(vm, func(p vmruntime.PressureStatus) bool { return p.ObservedAt.Sub(grown.ObservedAt) > 5*time.Second })
	if steady.Changes != grown.Changes || steady.MemoryMiB != 512 || steady.Failures != 0 || steady.OOMKills != 0 {
		t.Fatal(steady)
	}

	// Restore a reduced worker before giving it the next claim.
	s.drive(job.Attempt, 0, 0)
	api.pressure(vm, func(p vmruntime.PressureStatus) bool { return p.MemoryMiB == 448 })
	api.submit("next", 202)
	if j := api.submit("next", 200); j.Attempts != 0 {
		t.Fatal(j)
	}
	s.finish(api, job)
	next := api.running("next")
	if next.Worker != job.Worker {
		t.Fatal(next)
	}
	s.drive(next.Attempt, 0, 0)
	api.assertSize(vm, vmruntime.Size{CPUs: 2, MemoryMiB: 512})
	s.finish(api, next)
	api.waitStandby()
	api.assertSize(vm, vmruntime.Size{CPUs: 1, MemoryMiB: 384})
	api.waitZero()
}

// A blocked object read keeps a real worker busy without engine metrics. A
// missing monitor must invalidate a partial window. A spare slot on a reduced
// worker must restore full capacity before the second task can run.
func TestActivePressureGapAndConcurrentAdmission(t *testing.T) {
	pair := vmnodes.Pair(t)
	const window = 2400 * time.Millisecond
	api := startVMController(t, 1, "--vm-hosts="+pair.RegistryPath, "--max-workers=1", "--max-attempts=1", "--slots=2",
		"--interval=400ms", "--vm-auto-resize", "--vm-pressure-interval=400ms", "--vm-scale-down-after="+window.String(),
		"--vm-resize-cooldown=2400ms", "--vm-min-cpus=2", "--vm-min-memory-mib=480", "--idle-timeout=2s")
	api.submit("held", 202)
	select {
	case <-api.started:
	case <-api.ctx.Done():
		t.Fatal("missing held read")
	}
	job := api.running("held")
	vm := api.onlyVM()
	api.pressure(vm, func(p vmruntime.PressureStatus) bool { return p.CPUPercent >= 0 })
	paths, err := filepath.Glob(filepath.Join(pair.Nodes["a"].Dir, "stz-vm-*", "qmp"))
	if err != nil || len(paths) != 1 {
		t.Fatal(paths, err)
	}
	path := paths[0]
	if err := os.Rename(path, path+".off"); err != nil {
		t.Fatal(err)
	}
	time.Sleep(window + time.Second)
	if p := api.onlyVM().Pressure; p == nil || p.State != "unavailable" || !strings.Contains(p.Reason, "QMP") || p.Changes != 0 || p.Failures != 0 {
		t.Fatalf("lost monitor: %+v", p)
	}
	resumed := time.Now()
	if err := os.Rename(path+".off", path); err != nil {
		t.Fatal(err)
	}
	p := api.pressure(vm, func(p vmruntime.PressureStatus) bool { return p.MemoryMiB == 480 })
	if p.Reason != "" || p.Changes != 1 || p.Failures != 0 || p.CPUs != 2 || p.LastAction != "reduce_memory" || p.ChangedAt.Sub(resumed) < window {
		t.Fatal(p)
	}
	api.submit("concurrent", 202)
	second := api.waitResult("concurrent", 1)
	if second.Worker != job.Worker || api.onlyVM().UID != vm.UID {
		t.Fatal("second slot provisioned a new VM")
	}
	api.assertSize(vm, vmruntime.Size{CPUs: 2, MemoryMiB: 512})
	if got := api.running("held"); got.Attempt != job.Attempt {
		t.Fatal("lost original attempt")
	}
	api.release()
	api.waitResult("held", 1)
	api.waitZero()
}
