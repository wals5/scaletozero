package guest

import (
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"

	"github.com/wals5/scaletozero/internal/protocol"
)

// Only PID 1 may write sysfs. The engine and compute_ctl run unprivileged.
type agent struct {
	id, token       string
	cpuDir, procDir string
	mu              sync.Mutex
	// Keep the ID stable throughout a resources request, including hotplug.
	identity sync.RWMutex
	template *template
}

func NewHandler(config Config) http.Handler {
	a := &agent{id: config.ID, token: config.Token, cpuDir: "/sys/devices/system/cpu", procDir: "/proc"}
	if config.Template {
		a.template = &template{id: config.ID, setClock: setClock, endpoint: "http://127.0.0.1:9090/bind"}
	}
	return a
}

func (a *agent) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if a.token == "" || len(r.Header.Values("Authorization")) != 1 ||
		subtle.ConstantTimeCompare([]byte(r.Header.Get("Authorization")), []byte("Bearer "+a.token)) != 1 {
		http.Error(w, "unauthorized", http.StatusUnauthorized)
		return
	}
	if r.URL.Path == "/activate" {
		a.activate(w, r)
		return
	}
	a.identity.RLock()
	defer a.identity.RUnlock()
	if a.id == "" || len(r.Header.Values(protocol.WorkerIDHeader)) != 1 || r.Header.Get(protocol.WorkerIDHeader) != a.id {
		http.Error(w, "worker identity mismatch", http.StatusConflict)
		return
	}
	if r.URL.Path == "/memory-pressure" && r.Method == http.MethodGet {
		if a.template != nil && a.id == a.template.id {
			http.Error(w, "template not activated", http.StatusConflict)
			return
		}
		a.memoryAlert(w, r)
		return
	}
	if r.URL.Path != "/resources" {
		http.NotFound(w, r)
		return
	}
	if t := a.template; t != nil && a.id == t.id && (r.Method != http.MethodGet || t.pending != "") {
		http.Error(w, "template not activated", http.StatusConflict)
		return
	}
	var desired struct {
		CPUs int `json:"cpus"`
	}
	switch r.Method {
	case http.MethodGet:
	case http.MethodPut:
		dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, 4096))
		dec.DisallowUnknownFields()
		if dec.Decode(&desired) != nil || dec.Decode(new(any)) != io.EOF || desired.CPUs < 1 {
			http.Error(w, "invalid CPU count", http.StatusBadRequest)
			return
		}
	default:
		w.Header().Set("Allow", "GET, PUT")
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	status, err := a.resources(desired.CPUs)
	if errors.Is(err, errCapacity) {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	if err != nil {
		http.Error(w, "resources unavailable", http.StatusServiceUnavailable)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(status)
}

var errCapacity = errors.New("CPU count exceeds guest capacity")

type cpuState struct {
	path   string
	online bool
}

func (a *agent) resources(desired int) (Resources, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	before, cpus, err := a.snapshot()
	if err != nil || desired == 0 {
		return before, err
	}
	if desired > len(cpus) {
		return Resources{}, errCapacity
	}
	for i, cpu := range cpus {
		if cpu.online != (i < desired) {
			return a.resize(cpus, desired, writeOnline)
		}
	}
	return before, nil
}

// Linux hotplug is per CPU. Restore the exact previous mask if a later
// write fails, or if the guest cannot confirm a consistent final sample.
func (a *agent) resize(before []cpuState, desired int, write func(string, bool) error) (res Resources, err error) {
	var attempted []cpuState
	defer func() {
		if err != nil {
			for _, cpu := range slices.Backward(attempted) {
				if online, readErr := cpuOnline(cpu.path); readErr == nil && online == cpu.online {
					continue
				}
				err = errors.Join(err, write(cpu.path, cpu.online))
			}
		}
	}()
	for i, cpu := range before {
		enable := i < desired
		if cpu.online == enable {
			continue
		}
		// A failed write or close does not establish the kernel's final state.
		attempted = append(attempted, cpu)
		if err := write(cpu.path, enable); err != nil {
			return Resources{}, err
		}
	}
	res, after, err := a.snapshot()
	if err != nil {
		return Resources{}, err
	}
	if len(after) != len(before) || res.CPUs != desired {
		return Resources{}, errors.New("CPU resize not confirmed")
	}
	for i, cpu := range after {
		if cpu.online != (i < desired) {
			return Resources{}, errors.New("unexpected online CPU mask")
		}
	}
	return res, nil
}

func writeOnline(path string, enable bool) error {
	target := "0"
	if enable {
		target = "1"
	}
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_TRUNC, 0)
	if err != nil {
		return err
	}
	_, err = f.WriteString(target)
	return errors.Join(err, f.Close())
}

// QEMU presents a fixed, contiguous topology. Linux may omit cpu0/online
// for the non-hotpluggable boot CPU. Never count an explicitly offline CPU0.
func (a *agent) snapshot() (Resources, []cpuState, error) {
	dirs, err := filepath.Glob(filepath.Join(a.cpuDir, "cpu[0-9]*"))
	if err != nil || len(dirs) == 0 || filepath.Base(dirs[0]) != "cpu0" {
		return Resources{}, nil, errors.New("missing CPU topology")
	}
	cpus := make([]cpuState, len(dirs))
	var online int
	for i := range cpus {
		path := filepath.Join(a.cpuDir, fmt.Sprintf("cpu%d/online", i))
		active, err := cpuOnline(path)
		if i == 0 && errors.Is(err, os.ErrNotExist) {
			active, err = true, nil
		}
		if err != nil {
			return Resources{}, nil, err
		}
		if i == 0 && !active {
			return Resources{}, nil, errors.New("boot CPU is offline")
		}
		cpus[i] = cpuState{path, active}
		if active {
			online++
		}
	}
	data, err := os.ReadFile(filepath.Join(a.procDir, "meminfo"))
	if err != nil {
		return Resources{}, nil, err
	}
	meminfo := string(data)
	available, ok := memoryMiB(meminfo, "MemAvailable:")
	if !ok {
		return Resources{}, nil, errors.New("MemAvailable missing or invalid")
	}
	return Resources{CPUs: online, AvailableMiB: available, Pressure: samplePressure(a.procDir, meminfo)}, cpus, nil
}

func cpuOnline(path string) (bool, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return false, err
	}
	switch strings.TrimSpace(string(b)) {
	case "0":
		return false, nil
	case "1":
		return true, nil
	default:
		return false, errors.New("invalid CPU state")
	}
}
