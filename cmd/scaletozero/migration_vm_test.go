//go:build vmtest

package main

import (
	"bufio"
	"fmt"
	"net/http"
	"os"
	"strconv"
	"testing"
	"time"

	"github.com/wals5/scaletozero/internal/api"
	"github.com/wals5/scaletozero/internal/testutil/vmnodes"
)

// Keep reading the same HTTP response while the control API moves its guest.
// The largest client-visible gap includes the nominal 10 ms heartbeat period,
// scheduling and network delays. QEMU measures source downtime separately.
func TestVMMigrationLatency(t *testing.T) {
	trials := 1
	if raw := os.Getenv("STZ_MIGRATION_TRIALS"); raw != "" {
		n, err := strconv.Atoi(raw)
		if err != nil || n < 1 {
			t.Fatalf("STZ_MIGRATION_TRIALS must be a positive integer, got %q", raw)
		}
		trials = n
	}
	finish, attempts := serviceStore(t)
	registry := os.Getenv("STZ_MIGRATION_HOSTS")
	if registry == "" {
		registry = vmnodes.PairWithInitrd(t, "../../bin/vm/pressure.cpio.gz").RegistryPath
	}
	a := &vmController{t: t, timeout: 90*time.Second + time.Duration(trials)*30*time.Second}
	a.start("/engine", "STZ_LOAD_URL", "--vm-hosts="+registry, "--adapter=service",
		"--endpoint=127.0.0.1:0", "--max-workers=1")
	var pool api.Pool
	a.request("pool", "", 200, &pool)
	req, err := http.NewRequestWithContext(a.ctx, "GET", pool.Endpoint+"/ticks", nil)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	id := resp.Header.Get("X-Stream-ID")
	if resp.StatusCode != 200 || id == "" {
		t.Fatal(resp.Status, id)
	}
	vm := a.onlyVM()
	if vm.Host != "a" || vm.LastMigration != nil {
		t.Fatalf("unexpected initial VM: %+v", vm)
	}

	lines := bufio.NewScanner(resp.Body)
	seq := 0
	var previous time.Time
	next := func() time.Duration {
		t.Helper()
		if !lines.Scan() || lines.Text() != strconv.Itoa(seq) {
			t.Fatalf("expected heartbeat %d, got %q (%v)", seq, lines.Text(), lines.Err())
		}
		seq++
		now := time.Now()
		gap := now.Sub(previous)
		previous = now
		return gap
	}
	var gaps []time.Duration
	target := "b"
	for trial := 1; trial <= trials; trial++ {
		next() // Exclude VM creation and inventory checks from each baseline.
		var baseline, gap time.Duration
		for range 100 {
			baseline = max(baseline, next())
		}
		done := make(chan error, 1)
		go func() {
			body := fmt.Sprintf(`{"uid":%q,"target":%q}`, vm.UID, target)
			done <- a.call("vms/"+vm.ID+"/migrate", body, 204, nil)
		}()
		for done != nil {
			gap = max(gap, next())
			select {
			case err := <-done:
				if err != nil {
					t.Fatal(err)
				}
				done = nil
			default:
			}
		}
		// Include the first interval that starts after the migration response.
		gap = max(gap, next())
		moved := a.onlyVM()
		if moved.UID != vm.UID || moved.ID != vm.ID || moved.Host != target || moved.Exited {
			t.Fatalf("worker changed or failed to move: %+v", moved)
		}
		m := moved.LastMigration
		if m == nil || m.TotalUS <= 0 || m.TotalUS != m.PrepareUS+m.TransferUS+m.SwitchUS+m.ResumeUS+m.CleanupUS ||
			m.QMPDowntimeMS == nil || *m.QMPDowntimeMS < 0 {
			t.Fatalf("invalid migration timing: %+v", m)
		}
		gaps = append(gaps, gap)
		t.Logf("trial=%d from=%s to=%s baseline_max_ms=%.3f client_max_gap_ms=%.3f qmp_downtime_ms=%d prepare_us=%d transfer_us=%d switch_us=%d resume_us=%d cleanup_us=%d total_us=%d",
			trial, vm.Host, target, baseline.Seconds()*1000, gap.Seconds()*1000, *m.QMPDowntimeMS,
			m.PrepareUS, m.TransferUS, m.SwitchUS, m.ResumeUS, m.CleanupUS, m.TotalUS)
		target, vm = vm.Host, moved
	}

	finish.Store(true)
	for lines.Scan() && lines.Text() == strconv.Itoa(seq) {
		seq++
	}
	if lines.Text() != fmt.Sprintf("end %d", seq) || lines.Scan() || lines.Err() != nil {
		t.Fatalf("incomplete stream at %d: %q (%v)", seq, lines.Text(), lines.Err())
	}
	if _, ok := attempts.LoadAndDelete(id); !ok {
		t.Fatal("missing stream", id)
	}
	attempts.Range(func(k, v any) bool { t.Error("unexpected replay", k); return true })
	for len(a.list()) != 0 {
		time.Sleep(100 * time.Millisecond)
	}
	t.Logf("n=%d heartbeats=%d median_client_max_gap_ms=%.3f", trials, seq, medianMS(gaps))
}
