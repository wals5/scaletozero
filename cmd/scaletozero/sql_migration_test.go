//go:build vmtest && sqltest

package main

import (
	"bufio"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/wals5/scaletozero/internal/api"
	"github.com/wals5/scaletozero/internal/testutil/vmnodes"
	"github.com/wals5/scaletozero/internal/vmruntime"
)

type sqlResult struct {
	Row               []int
	Instance, Version string
	Queries           int
}

// Use one raw socket. Neither a reconnect nor an HTTP client retry is possible.
func runSQL(conn net.Conn, reader *bufio.Reader, endpoint, sql string) (sqlResult, error) {
	var result sqlResult
	req, err := http.NewRequest("POST", endpoint+"/query", strings.NewReader(sql))
	if err != nil {
		return result, err
	}
	if err := req.Write(conn); err != nil {
		return result, err
	}
	resp, err := http.ReadResponse(reader, req)
	if err != nil {
		return result, err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return result, err
	}
	if resp.StatusCode != http.StatusOK {
		return result, fmt.Errorf("SQL returned %s: %s", resp.Status, body)
	}
	err = json.Unmarshal(body, &result)
	return result, err
}

// GET supplies fresh input after each wake. POST holds one outbound request
// from inside the SQL function until the destination has been checked.
type sqlGate struct {
	units, reads atomic.Int32
	expectSleep  atomic.Bool
	entered      chan string
	release      chan struct{}
}

func newSQLGate(t *testing.T) *sqlGate {
	t.Helper()
	gate := &sqlGate{entered: make(chan string), release: make(chan struct{})}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet && r.URL.Path == "/inputs/units" {
			gate.reads.Add(1)
			fmt.Fprint(w, gate.units.Load())
			return
		}
		if r.Method != http.MethodPost || !gate.expectSleep.Swap(false) {
			t.Error("unexpected or repeated SQL function call")
			http.Error(w, "duplicate sleep", http.StatusConflict)
			return
		}
		select {
		case gate.entered <- r.URL.Path:
		case <-t.Context().Done():
			return
		}
		select {
		case <-gate.release:
			w.WriteHeader(http.StatusNoContent)
		case <-t.Context().Done():
		}
	}))
	t.Cleanup(server.Close)
	t.Setenv("SQL_GATE", strings.Replace(server.Listener.Addr().String(), "127.0.0.1", "10.0.2.2", 1))
	return gate
}

func TestSQLLiveMigration(t *testing.T) {
	engine, initrd := os.Getenv("STZ_SQL_ENGINE"), os.Getenv("STZ_SQL_INITRD")
	registry := os.Getenv("STZ_SQL_HOSTS")
	memory := os.Getenv("STZ_SQL_MEMORY_MIB")
	mib, err := strconv.ParseInt(memory, 10, 64)
	if engine == "" || err != nil || (initrd == "" && registry == "") {
		t.Fatal("use make sql-migration-test to supply the engine and guest")
	}
	if initrd != "" && registry != "" {
		t.Fatal("supply only one of STZ_SQL_HOSTS or STZ_SQL_INITRD")
	}
	script, err := os.ReadFile("../../tests/sql_migration.py")
	if err != nil {
		t.Fatal(err)
	}
	if registry == "" {
		registry = vmnodes.PairWithInitrd(t, initrd).RegistryPath
	}
	a := &vmController{t: t, timeout: 25 * time.Minute}
	floor := mib - 64
	gate := newSQLGate(t)
	a.startCommand([]string{"python3", "-c", string(script), engine}, "SQL_GATE",
		"--vm-hosts="+registry, "--adapter=service", "--endpoint=127.0.0.1:0",
		"--vm-snapshot-dir="+t.TempDir(), "--vm-auto-resize", "--vm-pressure-interval=500ms",
		"--vm-scale-down-after=2500ms", "--vm-resize-cooldown=1500ms", fmt.Sprintf("--vm-min-memory-mib=%d", floor),
		"--max-workers=1", "--interval=600ms", "--vm-memory-mib="+memory, "--idle-timeout=3s", "--startup-timeout=15m")
	var p api.Pool
	a.request("pool", "", 200, &p)
	u, err := url.Parse(p.Endpoint)
	if err != nil {
		t.Fatal(err)
	}
	conn, err := net.DialTimeout("tcp", u.Host, 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	deadline, _ := a.ctx.Deadline()
	if err := conn.SetDeadline(deadline); err != nil {
		t.Fatal(err)
	}
	reader := bufio.NewReader(conn)
	query := func(sql string) (sqlResult, error) {
		return runSQL(conn, reader, u.String(), sql)
	}
	// A template preserves the initialized engine, never a previous request.
	var instance string
	var wakes int32
	seen := make(map[string]bool)
	wake := func(input int32, startup string) vmruntime.Info {
		t.Helper()
		gate.units.Store(input)
		wakes++
		start := time.Now()
		result, err := query("SELECT ? + 3")
		elapsed := time.Since(start)
		if err != nil || !slices.Equal(result.Row, []int{int(input) + 3}) || result.Queries != 1 || result.Instance == "" || result.Version == "" {
			t.Fatalf("%s first query: %+v err=%v", startup, result, err)
		}
		if reads := gate.reads.Load(); reads != wakes {
			t.Fatalf("%d wakes, %d input reads", wakes, reads)
		}
		vm := a.onlyVM()
		if vm.Host != "a" || vm.UID == "" || vm.ID == "" || seen[vm.UID] || seen[vm.ID] || vm.Startup != startup || vm.SnapshotBytes <= 0 {
			t.Fatalf("unexpected %s guest: %+v", startup, vm)
		}
		seen[vm.UID], seen[vm.ID] = true, true
		if instance == "" {
			instance = result.Instance
		} else if result.Instance != instance {
			t.Fatal("lost initialized engine state", result.Instance)
		}
		t.Logf("%s %s %s client=%v uid=%s query=%v row=%v", engine, result.Version, startup, conn.LocalAddr(), vm.UID, elapsed.Round(time.Millisecond), result.Row)
		return vm
	}
	wake(10, "template")
	a.waitZero()
	vm := wake(40, "snapshot")
	for i, target := range []string{"b", "a"} {
		before := a.onlyVM().Pressure
		if before == nil {
			t.Fatal("missing pressure controller")
		}
		start := time.Now()
		done := make(chan error, 1)
		var long sqlResult
		gate.expectSleep.Store(true)
		go func() {
			var err error
			long, err = query("SELECT sleep(12), 6*7")
			done <- err
		}()
		select {
		case path := <-gate.entered:
			if path != "/"+instance {
				t.Fatal("SQL callback from another instance", path)
			}
		case err := <-done:
			t.Fatalf("query finished before sleep: %+v %v", long, err)
		case <-a.ctx.Done():
			t.Fatal("timed out waiting for sleep")
		}
		// Cross the idle deadline before maintenance can mask a lost lease.
		time.Sleep(4 * time.Second)
		a.request("pool", "", 200, &p)
		if p.Running != 1 || p.Draining != 0 {
			t.Fatalf("expected one active query before move: %+v %+v", p, vm)
		}
		// A blocked SQL function can coexist with busy engine threads.
		// Require a fresh memory reduction and preserve the observed CPU count.
		// TestActivePressure drives CPU utilization deterministically.
		low := a.pressure(vm, func(p vmruntime.PressureStatus) bool {
			return p.Changes > before.Changes && p.MemoryMiB == floor
		})
		if low.CPUs < 1 || low.CPUs > vm.MaxCPUs {
			t.Fatal("invalid online CPU count", low)
		}
		a.request("vms/"+vm.ID+"/migrate", fmt.Sprintf(`{"uid":%q,"target":%q}`, vm.UID, target), 204, nil)
		moved := a.onlyVM()
		m := moved.LastMigration
		if moved.UID != vm.UID || moved.ID != vm.ID || moved.Host != target || moved.Exited || m == nil || m.QMPDowntimeMS == nil {
			t.Fatalf("move failed: %+v", moved)
		}
		a.assertSize(moved, low.Size)
		select {
		case gate.release <- struct{}{}:
		case err := <-done:
			t.Fatalf("query ended during move: %+v %v", long, err)
		case <-a.ctx.Done():
			t.Fatal("lost SQL gate")
		}
		if err := <-done; err != nil || !slices.Equal(long.Row, []int{0, 42}) || long.Instance != instance || long.Queries != 2*i+2 {
			t.Fatalf("long query: %+v %v", long, err)
		}
		elapsed := time.Since(start)
		follow, err := query("SELECT 40+3")
		if err != nil || !slices.Equal(follow.Row, []int{43}) || follow.Instance != instance || follow.Queries != 2*i+3 {
			t.Fatalf("follow-up: %+v %v", follow, err)
		}
		t.Logf("%s %s -> %s migration=%.3fms qmp_downtime=%dms query=%v row=%v follow_up=%v", engine, vm.Host, target, float64(m.TotalUS)/1000, *m.QMPDowntimeMS, elapsed.Round(time.Millisecond), long.Row, follow.Row)
		vm = moved
	}
	a.waitZero()
	wake(50, "snapshot")
	a.waitZero()
	if reads := gate.reads.Load(); reads != wakes {
		t.Fatalf("%d wakes, %d input reads after shutdown", wakes, reads)
	}
	t.Log("two sleep calls, two moves on one client socket, zero VMs after idle")
}
