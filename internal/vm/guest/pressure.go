package guest

import (
	"encoding/json"
	"errors"
	"math"
	"os"
	"path/filepath"
	"strconv"
	"strings"
)

// The aggregate "cpu" row includes time on offline CPUs. Exclude guest
// and guest_nice, which Linux already counts in user and nice.
func samplePressure(procDir, meminfo string) *Pressure {
	free, ok := memoryMiB(meminfo, "MemFree:")
	if !ok {
		return nil
	}
	stat, err := os.ReadFile(filepath.Join(procDir, "stat"))
	if err != nil {
		return nil
	}
	cpu := procField(string(stat), "cpu")
	if len(cpu) < 8 {
		return nil
	}
	p := Pressure{FreeMiB: free}
	for i, field := range cpu[:8] {
		ticks, err := strconv.ParseUint(field, 10, 64)
		if err != nil || ticks > math.MaxUint64-p.TotalTicks {
			return nil
		}
		p.TotalTicks += ticks
		if i != 3 && i != 4 { // idle and iowait
			p.BusyTicks += ticks
		}
	}
	b, err := os.ReadFile(filepath.Join(procDir, "vmstat"))
	if err != nil {
		return nil
	}
	vmstat := string(b)
	p.OOMKills, ok = vmCounter(vmstat, "oom_kill")
	if !ok {
		return nil
	}
	p.DirectScans, ok = vmCounter(vmstat, "pgscan_direct")
	if !ok || !p.valid() {
		return nil
	}
	return &p
}

// Match exact labels (e.g. pgscan_direct vs pgscan_direct_throttle).
// Reject duplicate rows instead of silently choosing one.
func procField(data, key string) []string {
	var row []string
	for line := range strings.SplitSeq(data, "\n") {
		line = strings.TrimSpace(line)
		if !strings.HasPrefix(line, key) {
			continue
		}
		fields := strings.Fields(line)
		if fields[0] != key {
			continue
		}
		if row != nil {
			return nil
		}
		row = fields[1:]
	}
	return row
}

func memoryMiB(meminfo, key string) (int64, bool) {
	row := procField(meminfo, key)
	if len(row) != 2 || row[1] != "kB" {
		return 0, false
	}
	kb, err := strconv.ParseUint(row[0], 10, 63)
	return int64(kb / 1024), err == nil
}

func vmCounter(vmstat, key string) (uint64, bool) {
	row := procField(vmstat, key)
	if len(row) != 1 {
		return 0, false
	}
	n, err := strconv.ParseUint(row[0], 10, 64)
	return n, err == nil
}

func (p Pressure) valid() bool {
	return p.TotalTicks > 0 && p.BusyTicks <= p.TotalTicks && p.FreeMiB >= 0 && p.FreeMiB <= math.MaxInt64/1024
}

// UnmarshalJSON keeps basic resource queries usable with older guests and
// malformed optional telemetry. A genuine zero differs from a missing field.
func (r *Resources) UnmarshalJSON(data []byte) error {
	var wire struct {
		CPUs         int             `json:"cpus"`
		AvailableMiB *int64          `json:"available_mib"`
		Pressure     json.RawMessage `json:"pressure"`
	}
	if err := json.Unmarshal(data, &wire); err != nil {
		return err
	}
	// Missing MemAvailable must not look like a genuine zero under load.
	if wire.CPUs < 1 || wire.AvailableMiB == nil || *wire.AvailableMiB < 0 || *wire.AvailableMiB > math.MaxInt64/1024 {
		return errors.New("missing or invalid guest capacity")
	}
	*r = Resources{CPUs: wire.CPUs, AvailableMiB: *wire.AvailableMiB}
	var fields struct {
		BusyTicks   *uint64 `json:"busy_ticks"`
		TotalTicks  *uint64 `json:"total_ticks"`
		FreeMiB     *int64  `json:"free_mib"`
		OOMKills    *uint64 `json:"oom_kills"`
		DirectScans *uint64 `json:"direct_scans"`
	}
	if len(wire.Pressure) == 0 || json.Unmarshal(wire.Pressure, &fields) != nil ||
		fields.BusyTicks == nil || fields.TotalTicks == nil || fields.FreeMiB == nil || fields.OOMKills == nil || fields.DirectScans == nil {
		return nil
	}
	p := Pressure{*fields.BusyTicks, *fields.TotalTicks, *fields.FreeMiB, *fields.OOMKills, *fields.DirectScans}
	if p.valid() {
		r.Pressure = &p
	}
	return nil
}
