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
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/wals5/scaletozero/internal/api"
	"github.com/wals5/scaletozero/internal/testutil/vmnodes"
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

func TestSQLLiveMigration(t *testing.T) {
	engine, initrd := os.Getenv("STZ_SQL_ENGINE"), os.Getenv("STZ_SQL_INITRD")
	memory := os.Getenv("STZ_SQL_MEMORY_MIB")
	if engine == "" || memory == "" || initrd == "" {
		t.Fatal("use make sql-migration-test to supply the engine and guest")
	}
	script, err := os.ReadFile("../../tests/sql_migration.py")
	if err != nil {
		t.Fatal(err)
	}
	nodes := vmnodes.PairWithInitrd(t, initrd)
	a := &vmController{t: t, timeout: 25 * time.Minute}
	// Hold an outbound request from inside the SQL function across the move.
	var expectSleep atomic.Bool
	entered := make(chan string)
	release := make(chan struct{})
	gate := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !expectSleep.Swap(false) {
			t.Error("unexpected or repeated SQL function call")
			http.Error(w, "duplicate sleep", http.StatusConflict)
			return
		}
		select {
		case entered <- r.URL.Path:
		case <-t.Context().Done():
			return
		}
		select {
		case <-release:
			w.WriteHeader(http.StatusNoContent)
		case <-t.Context().Done():
		}
	}))
	t.Cleanup(gate.Close)
	t.Setenv("SQL_GATE", strings.Replace(gate.Listener.Addr().String(), "127.0.0.1", "10.0.2.2", 1))
	a.startCommand([]string{"python3", "-c", string(script), engine}, "SQL_GATE",
		"--vm-hosts="+nodes.RegistryPath, "--adapter=service", "--endpoint=127.0.0.1:0",
		"--max-workers=1", "--vm-memory-mib="+memory, "--idle-timeout=3s", "--startup-timeout=15m")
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
	const short = "SELECT 40+3"
	warm, err := query(short)
	if err != nil || !slices.Equal(warm.Row, []int{43}) || warm.Queries != 1 || warm.Instance == "" || warm.Version == "" {
		t.Fatalf("warmup: %+v %v", warm, err)
	}
	vm := a.onlyVM()
	if vm.Host != "a" || vm.UID == "" {
		t.Fatalf("unexpected initial guest: %+v", vm)
	}
	t.Logf("%s %s client=%v instance=%s uid=%s", engine, warm.Version, conn.LocalAddr(), warm.Instance, vm.UID)
	for i, target := range []string{"b", "a"} {
		start := time.Now()
		done := make(chan error, 1)
		var long sqlResult
		expectSleep.Store(true)
		go func() {
			var err error
			long, err = query("SELECT sleep(12), 6*7")
			done <- err
		}()
		select {
		case path := <-entered:
			if path != "/"+warm.Instance {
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
		a.request("vms/"+vm.ID+"/migrate", fmt.Sprintf(`{"uid":%q,"target":%q}`, vm.UID, target), 204, nil)
		moved := a.onlyVM()
		m := moved.LastMigration
		if moved.UID != vm.UID || moved.ID != vm.ID || moved.Host != target || moved.Exited || m == nil || m.QMPDowntimeMS == nil {
			t.Fatalf("move failed: %+v", moved)
		}
		select {
		case release <- struct{}{}:
		case err := <-done:
			t.Fatalf("query ended during move: %+v %v", long, err)
		case <-a.ctx.Done():
			t.Fatal("lost SQL gate")
		}
		if err := <-done; err != nil || !slices.Equal(long.Row, []int{0, 42}) || long.Instance != warm.Instance || long.Queries != 2*i+2 {
			t.Fatalf("long query: %+v %v", long, err)
		}
		elapsed := time.Since(start)
		follow, err := query(short)
		if err != nil || !slices.Equal(follow.Row, []int{43}) || follow.Instance != warm.Instance || follow.Queries != 2*i+3 {
			t.Fatalf("follow-up: %+v %v", follow, err)
		}
		t.Logf("%s %s -> %s migration=%.3fms qmp_downtime=%dms query=%v row=%v follow_up=%v", engine, vm.Host, target, float64(m.TotalUS)/1000, *m.QMPDowntimeMS, elapsed.Round(time.Millisecond), long.Row, follow.Row)
		vm = moved
	}
	a.waitZero()
	t.Log("two sleep calls, two moves on one client socket, zero VMs after idle")
}
