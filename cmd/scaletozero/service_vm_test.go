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

	"github.com/wals5/scaletozero/internal/api"
	"github.com/wals5/scaletozero/internal/testutil/vmnodes"
	"github.com/wals5/scaletozero/internal/vmruntime"
)

func serviceStore(t *testing.T, ids ...string) *atomic.Bool {
	t.Helper()
	var finish atomic.Bool
	var mu sync.Mutex
	starts := make(map[string]int)
	for _, id := range ids {
		starts[id] = 0
	}
	store := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		id := r.URL.Query().Get("attempt")
		mu.Lock()
		defer mu.Unlock()
		switch r.Method + " " + r.URL.Path {
		case "POST /start":
			if n, ok := starts[id]; !ok || n != 0 {
				t.Errorf("unexpected or repeated execution %q", id)
				w.WriteHeader(http.StatusConflict)
				return
			}
			starts[id]++
			w.WriteHeader(http.StatusNoContent)
		case "GET /load":
			if starts[id] != 1 {
				t.Errorf("poll without start %q", id)
				w.WriteHeader(http.StatusConflict)
				return
			}
			fmt.Fprintf(w, `{"done":%t}`, finish.Load())
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(func() {
		store.Close()
		for id, n := range starts {
			if n != 1 {
				t.Errorf("expected one execution of %q, got %d", id, n)
			}
		}
	})
	t.Setenv("STZ_LOAD_URL", strings.Replace(store.URL, "127.0.0.1", "10.0.2.2", 1))
	return &finish
}

// One stable URL, one unbroken response during migration, then a new VM.
// The service speaks HTTP and never sees task descriptors.
func TestServiceSnapshotMigration(t *testing.T) {
	finish := serviceStore(t, "template", "snapshot")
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
		req, err := http.NewRequestWithContext(a.ctx, http.MethodGet, p.Endpoint+"/query?attempt="+startup, nil)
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
		if err != nil || resp.StatusCode != 200 || first != startup+"\n" {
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
		previous = vm.UID
		a.waitZero()
		t.Logf("%s query completed once, worker released", startup)
	}
}
