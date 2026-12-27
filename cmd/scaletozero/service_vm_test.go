//go:build vmtest

package main

import (
	"bufio"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/wals5/scaletozero/internal/api"
	"github.com/wals5/scaletozero/internal/testutil/vmnodes"
	"github.com/wals5/scaletozero/internal/vmruntime"
)

func serviceStore(t *testing.T) (*atomic.Bool, *sync.Map) {
	var finish atomic.Bool
	var attempts sync.Map
	store := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		attempts.Store(r.URL.Query().Get("attempt"), true)
		fmt.Fprintf(w, `{"done":%t}`, finish.Load())
	}))
	t.Cleanup(store.Close)
	t.Setenv("STZ_LOAD_URL", strings.Replace(store.URL, "127.0.0.1", "10.0.2.2", 1))
	return &finish, &attempts
}

// One stable URL, one unbroken response during migration, then a new VM.
// The service speaks HTTP and never sees task descriptors.
func TestServiceSnapshotMigration(t *testing.T) {
	finish, attempts := serviceStore(t)
	pair := vmnodes.PairWithInitrd(t, "../../bin/vm/pressure.cpio.gz")
	a := &vmController{t: t}
	a.start("/engine", "STZ_LOAD_URL", "--vm-hosts="+pair.RegistryPath, "--adapter=service", "--endpoint=127.0.0.1:0",
		"--vm-snapshot-dir="+t.TempDir(), "--max-workers=1", "--vm-auto-resize", "--vm-pressure-interval=400ms",
		"--vm-scale-down-after=2s", "--vm-resize-cooldown=2s", "--vm-min-memory-mib=512")
	var p api.Pool
	a.request("pool", "", 200, &p)
	if p.Endpoint == "" || p.Workers != 0 {
		t.Fatal(p)
	}
	var previous string
	for _, startup := range []string{"template", "snapshot"} {
		req, err := http.NewRequestWithContext(a.ctx, http.MethodGet, p.Endpoint+"/query", nil)
		if err != nil {
			t.Fatal(err)
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { resp.Body.Close() })
		reader := bufio.NewReader(resp.Body)
		first, err := reader.ReadString('\n')
		if err != nil || resp.StatusCode != 200 {
			t.Fatal(resp.Status, first, err)
		}
		vm := a.onlyVM()
		if vm.Startup != startup || vm.Host != "a" || vm.UID == previous || vm.SnapshotBytes == 0 {
			t.Fatal(vm)
		}
		if previous == "" {
			// The query remains active beyond the idle deadline. The pressure
			// controller must see it as busy even without a queue entry.
			a.pressure(vm, func(p vmruntime.PressureStatus) bool { return p.CPUs == 1 })
			a.request("vms/"+vm.ID+"/migrate", fmt.Sprintf(`{"uid":%q,"target":"b"}`, vm.UID), 204, nil)
			if moved := a.onlyVM(); moved.UID != vm.UID || moved.Host != "b" {
				t.Fatal(moved)
			}
			finish.Store(true)
		}
		rest, err := io.ReadAll(reader)
		resp.Body.Close()
		if err != nil || string(rest) != first {
			t.Fatal("interrupted stream", first, string(rest), err)
		}
		id := strings.TrimSpace(first)
		if _, ok := attempts.LoadAndDelete(id); !ok {
			t.Fatal("missing query", id)
		}
		previous = vm.UID
		for len(a.list()) != 0 {
			time.Sleep(100 * time.Millisecond)
		}
		t.Logf("%s query %s completed, worker released", startup, id)
	}
	attempts.Range(func(k, v any) bool { t.Error("unexpected replay", k); return true })
}
