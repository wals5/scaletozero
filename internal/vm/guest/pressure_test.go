package guest

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

const (
	testStat   = "cpu   50 2 10 100 7 3 4 5 20 1\ncpu0  8 1 1 12 2 0 0 0 6 1\nintr 1234\n"
	testMem    = "MemFree:   23551 kB\nMemAvailable:  45057 kB\n"
	testVMStat = "pgscan_direct_throttle 808\npgscan_direct 432\noom_kill 2\n"
)

func writeProc(t *testing.T, a *agent, stat, meminfo, vmstat string) {
	t.Helper()
	for name, content := range map[string]string{"stat": stat, "meminfo": meminfo, "vmstat": vmstat} {
		if content == "" {
			continue
		}
		if err := os.WriteFile(filepath.Join(a.procDir, name), []byte(content), 0600); err != nil {
			t.Fatal(err)
		}
	}
}

func TestPressureSample(t *testing.T) {
	a := fixture(t)
	writeProc(t, a, testStat, testMem, testVMStat)
	want := Pressure{BusyTicks: 74, TotalTicks: 181, FreeMiB: 22, OOMKills: 2, DirectScans: 432}
	for _, op := range []struct {
		method, body string
		cpus         int
	}{
		{"GET", "", 3}, {"PUT", `{"cpus":1}`, 1},
	} {
		w := request(a, op.method, op.body)
		var res Resources
		if w.Code != 200 || json.Unmarshal(w.Body.Bytes(), &res) != nil || res.CPUs != op.cpus || res.AvailableMiB != 44 ||
			res.Pressure == nil || *res.Pressure != want {
			t.Fatalf("%s: %d %s", op.method, w.Code, w.Body)
		}
	}
}

func TestPressureOptional(t *testing.T) {
	for _, tc := range []struct{ name, stat, meminfo, vmstat string }{
		{"missing stat", "", testMem, testVMStat},
		{"missing vmstat", testStat, testMem, ""},
		{"no aggregate", "cpu0 1 2 3 4 5 6 7 8", testMem, testVMStat},
		{"short aggregate", "cpu 1 2 3 4 5 6 7", testMem, testVMStat},
		{"negative tick", "cpu 1 2 3 4 -5 6 7 8", testMem, testVMStat},
		{"noninteger tick", "cpu 1 2 x 4 5 6 7 8", testMem, testVMStat},
		{"duplicate aggregate", testStat + testStat, testMem, testVMStat},
		{"no ticks", "cpu 0 0 0 0 0 0 0 0 2 3", testMem, testVMStat},
		{"sum overflow", "cpu 18446744073709551615 0 0 0 1 0 0 0", testMem, testVMStat},
		{"missing free", testStat, "MemAvailable: 45057 kB", testVMStat},
		{"negative free", testStat, "MemFree: -1 kB\nMemAvailable: 45057 kB", testVMStat},
		{"wrong unit", testStat, "MemFree: 30 MB\nMemAvailable: 45057 kB", testVMStat},
		{"oversized free", testStat, "MemFree: 9223372036854775808 kB\nMemAvailable: 45057 kB", testVMStat},
		{"missing scans", testStat, testMem, "oom_kill 1\npgscan_direct_throttle 42"},
		{"missing kills", testStat, testMem, "pgscan_direct 0"},
		{"negative event", testStat, testMem, "pgscan_direct -1\noom_kill 0"},
		{"duplicate event", testStat, testMem, testVMStat + "pgscan_direct 3"},
		{"event overflow", testStat, testMem, "pgscan_direct 0\noom_kill 18446744073709551616"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a := fixture(t)
			writeProc(t, a, tc.stat, tc.meminfo, tc.vmstat)
			w := request(a, "PUT", `{"cpus":2}`)
			var res Resources
			if w.Code != 200 || json.Unmarshal(w.Body.Bytes(), &res) != nil || res.CPUs != 2 || res.AvailableMiB != 44 ||
				res.Pressure != nil || strings.Contains(w.Body.String(), `"pressure"`) {
				t.Fatalf("bad optional metrics should not block resize: %d %s", w.Code, w.Body)
			}
		})
	}
}

func TestPressureWire(t *testing.T) {
	// Zero free memory and idle or never-triggered counters are meaningful.
	const fields = `{"busy_ticks":0,"total_ticks":1,"free_mib":0,"oom_kills":0,"direct_scans":0}`
	const base = `{"cpus":2,"available_mib":8`
	res := Resources{CPUs: 2, AvailableMiB: 8, Pressure: &Pressure{TotalTicks: 1}}
	b, err := json.Marshal(res)
	if err != nil || string(b) != base+`,"pressure":`+fields+`}` {
		t.Fatalf("wire fields %s %v", b, err)
	}
	var got Resources
	if err := json.Unmarshal(b, &got); err != nil || got.Pressure == nil || *got.Pressure != *res.Pressure {
		t.Fatalf("lost valid zeros: %+v %v", got, err)
	}
	for _, bad := range []string{
		"", "null", "{}", "false",
		strings.Replace(fields, `"busy_ticks":0,`, "", 1),
		strings.Replace(fields, `"free_mib":0,`, "", 1),
		strings.Replace(fields, `"oom_kills":0,`, "", 1),
		strings.Replace(fields, `,"direct_scans":0`, "", 1),
		strings.Replace(fields, `"total_ticks":1`, `"total_ticks":0`, 1),
		strings.Replace(fields, `"free_mib":0`, `"free_mib":-1`, 1),
		strings.Replace(fields, `"busy_ticks":0`, `"busy_ticks":2`, 1),
		strings.Replace(fields, `"oom_kills":0`, `"oom_kills":null`, 1),
		strings.Replace(fields, `"direct_scans":0`, `"direct_scans":18446744073709551616`, 1),
	} {
		input := base
		if bad != "" {
			input += `,"pressure":` + bad
		}
		got = res
		if err := json.Unmarshal([]byte(input+"}"), &got); err != nil || got.Pressure != nil || got.CPUs != 2 || got.AvailableMiB != 8 {
			t.Fatalf("accepted or failed to isolate malformed sample %s: %+v %v", bad, got, err)
		}
	}
}

func TestMissingCapacityIsNotMemoryPressure(t *testing.T) {
	const telemetry = `"pressure":{"busy_ticks":0,"total_ticks":1,"free_mib":0,"oom_kills":0,"direct_scans":0}`
	var got Resources
	for _, bad := range []string{
		`{"cpus":2,` + telemetry + `}`,
		`{"cpus":2,"available_mib":null,` + telemetry + `}`,
		`{"cpus":2,"available_mib":-1,` + telemetry + `}`,
		`{"cpus":0,"available_mib":1,` + telemetry + `}`,
	} {
		if err := json.Unmarshal([]byte(bad), &got); err == nil {
			t.Fatalf("accepted missing or invalid resources: %s", bad)
		}
	}
	if err := json.Unmarshal([]byte(`{"cpus":2,"available_mib":0,`+telemetry+`}`), &got); err != nil || got.Pressure == nil || got.AvailableMiB != 0 {
		t.Fatalf("lost genuine memory pressure: %+v %v", got, err)
	}
}

func TestLinuxFreeAboveAvailable(t *testing.T) {
	// Linux deducts reserved pages from MemAvailable, so an idle guest
	// with little page cache can have MemFree > MemAvailable.
	a := fixture(t)
	writeProc(t, a, testStat, "MemFree: 197632 kB\nMemAvailable: 192512 kB\n", testVMStat)
	got, err := a.resources(0)
	if err != nil || got.AvailableMiB != 188 || got.Pressure == nil || got.Pressure.FreeMiB != 193 {
		t.Fatalf("valid Linux sample rejected: %+v %v", got, err)
	}
}
