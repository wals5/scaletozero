package guest

import (
	"encoding/json"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func fixture(t *testing.T) *agent {
	t.Helper()
	a := NewHandler(Config{ID: "guest", Token: "test-token"}).(*agent)
	a.cpuDir = t.TempDir()
	a.procDir = a.cpuDir
	if err := os.WriteFile(filepath.Join(a.procDir, "meminfo"), []byte("MemFree:  100 kB\nMemAvailable:   45057 kB\n"), 0600); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"cpu0", "cpu1", "cpu2"} {
		dir := filepath.Join(a.cpuDir, name)
		if err := os.Mkdir(dir, 0700); err != nil {
			t.Fatal(err)
		}
		if name != "cpu0" {
			if err := os.WriteFile(filepath.Join(dir, "online"), []byte("1\n"), 0600); err != nil {
				t.Fatal(err)
			}
		}
	}
	return a
}

func request(a *agent, method, body string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(method, "/resources", strings.NewReader(body))
	req.Header.Set("Authorization", "Bearer test-token")
	req.Header.Set("X-Worker-ID", "guest")
	w := httptest.NewRecorder()
	a.ServeHTTP(w, req)
	return w
}

func TestCPUResize(t *testing.T) {
	a := fixture(t)
	for _, step := range []struct {
		method, body string
		want         int
	}{
		{"GET", "", 3}, {"PUT", `{"cpus":1}`, 1}, {"GET", "", 1}, {"PUT", `{"cpus":1}`, 1},
		{"PUT", `{"cpus":2}`, 2}, {"PUT", `{"cpus":3}`, 3},
	} {
		w := request(a, step.method, step.body)
		var res Resources
		if w.Code != 200 || json.Unmarshal(w.Body.Bytes(), &res) != nil || res.CPUs != step.want || res.AvailableMiB != 44 {
			t.Fatalf("resize %+v returned %d %s", step, w.Code, w.Body)
		}
	}
	if _, err := os.Stat(filepath.Join(a.cpuDir, "cpu0/online")); !os.IsNotExist(err) {
		t.Fatal("CPU 0 was modified")
	}
}

func TestRejectInvalidResize(t *testing.T) {
	a := fixture(t)
	for _, body := range []string{"", `{}`, `{"cpus":0}`, `{"cpus":4}`, `{"cpus":-1}`, `{"cpus":1}{}`, `{"cpus":1,"other":2}`, strings.Repeat(" ", 5000)} {
		if w := request(a, "PUT", body); w.Code != 400 {
			t.Fatalf("invalid request returned %d", w.Code)
		}
	}
	if w := request(a, "POST", ""); w.Code != 405 {
		t.Fatal(w.Code)
	}
	for _, test := range []struct {
		token, id, path string
		status          int
	}{
		{"", "guest", "/resources", 401}, {"test-token", "wrong", "/resources", 409}, {"test-token", "guest", "/bad", 404},
	} {
		req := httptest.NewRequest("PUT", test.path, strings.NewReader(`{"cpus":1}`))
		req.Header.Set("Authorization", "Bearer "+test.token)
		req.Header.Set("X-Worker-ID", test.id)
		w := httptest.NewRecorder()
		a.ServeHTTP(w, req)
		if w.Code != test.status {
			t.Fatalf("expected %d got %d", test.status, w.Code)
		}
	}
	if res, err := a.resources(0); err != nil || res.CPUs != 3 {
		t.Fatalf("unexpected resource change %+v %v", res, err)
	}
}

func TestIncompleteResourceData(t *testing.T) {
	for _, test := range []struct{ file, data string }{
		{"cpu1/online", "?"}, {"cpu1/online", ""}, {"meminfo", "MemFree: 30000 kB"},
		{"meminfo", "MemAvailable: 2 MB"}, {"meminfo", "MemAvailable: -42 kB"},
	} {
		a := fixture(t)
		if err := os.WriteFile(filepath.Join(a.cpuDir, test.file), []byte(test.data), 0600); err != nil {
			t.Fatal(err)
		}
		if w := request(a, "GET", ""); w.Code != 503 {
			t.Fatalf("accepted invalid %s: %d", test.file, w.Code)
		}
	}
}

func TestResizePreflight(t *testing.T) {
	for _, bad := range []struct{ path, value string }{
		{"cpu2/online", "unknown"},
		{"meminfo", "MemFree: 1024 kB\n"},
		{"cpu0/online", "0\n"},
	} {
		t.Run(bad.path, func(t *testing.T) {
			a := fixture(t)
			if err := os.WriteFile(filepath.Join(a.cpuDir, bad.path), []byte(bad.value), 0600); err != nil {
				t.Fatal(err)
			}
			if w := request(a, "PUT", `{"cpus":1}`); w.Code != 503 {
				t.Fatalf("invalid preflight returned %d", w.Code)
			}
			// cpu1 sorts before the broken cpu2. No earlier CPU should be
			// offlined just because its own state was readable.
			got, err := os.ReadFile(filepath.Join(a.cpuDir, "cpu1/online"))
			if err != nil || string(got) != "1\n" {
				t.Fatalf("cpu1 changed before preflight completed: %q %v", got, err)
			}
		})
	}
}

func TestResizeRestoresPriorMask(t *testing.T) {
	for _, failure := range []string{"write", "late failure", "readback", "meminfo"} {
		t.Run(failure, func(t *testing.T) {
			a := fixture(t)
			_, before, err := a.snapshot()
			if err != nil {
				t.Fatal(err)
			}
			// Simulate failure after the kernel has already offlined CPU1.
			second := false
			_, err = a.resize(before, 1, func(path string, enable bool) error {
				if path == before[2].path && !enable {
					second = true
					if active, err := cpuOnline(before[1].path); err != nil || active {
						t.Fatalf("first write missing: %v %v", active, err)
					}
					switch failure {
					case "write":
						return os.ErrPermission
					case "late failure":
						if err := writeOnline(path, enable); err != nil {
							t.Fatal(err)
						}
						return os.ErrClosed
					case "readback":
						return nil // a write that failed to change the online mask
					case "meminfo":
						if err := os.WriteFile(filepath.Join(a.procDir, "meminfo"), nil, 0600); err != nil {
							t.Fatal(err)
						}
					}
				}
				return writeOnline(path, enable)
			})
			if err == nil || !second {
				t.Fatalf("failed to exercise partial resize: %v", err)
			}
			for _, cpu := range before[1:] {
				if got, err := cpuOnline(cpu.path); err != nil || got != cpu.online {
					t.Fatalf("online state not restored for %s: %v %v", cpu.path, got, err)
				}
			}
		})
	}
}

func TestResizeReconcilesNoncontiguousMask(t *testing.T) {
	a := fixture(t)
	if err := writeOnline(filepath.Join(a.cpuDir, "cpu1/online"), false); err != nil {
		t.Fatal(err)
	}
	// CPUs 0 and 2 are online. A two-CPU request still needs to reconcile
	// the individual online attributes to a contiguous guest topology.
	if w := request(a, "PUT", `{"cpus":2}`); w.Code != 200 {
		t.Fatalf("resize failed: %d %s", w.Code, w.Body)
	}
	res, cpus, err := a.snapshot()
	if err != nil || res.CPUs != 2 || !cpus[1].online || cpus[2].online {
		t.Fatalf("wrong mask: %v %v", cpus, err)
	}
}
