// Package guest defines the boot and resource contracts of an isolated worker.
package guest

// Config is passed through QEMU fw_cfg. It contains secrets and must not be logged.
type Config struct {
	Template bool     `json:"template,omitempty"`
	ID       string   `json:"id"`
	Token    string   `json:"token"`
	Args     []string `json:"args"`
	Env      []string `json:"env"`
}

// Activation assigns a restored template to a single worker.
type Activation struct {
	ID       string `json:"id"`
	UnixNano int64  `json:"unix_nano"`
}

// Resources reports online CPUs and reclaimable memory as seen by Linux.
type Resources struct {
	CPUs         int       `json:"cpus"`
	AvailableMiB int64     `json:"available_mib"`
	Pressure     *Pressure `json:"pressure,omitempty"`
}

// Pressure is an optional Linux snapshot. The counters are cumulative
// since boot. FreeMiB is the amount currently free, before reclaim.
type Pressure struct {
	BusyTicks   uint64 `json:"busy_ticks"`
	TotalTicks  uint64 `json:"total_ticks"`
	FreeMiB     int64  `json:"free_mib"`
	OOMKills    uint64 `json:"oom_kills"`
	DirectScans uint64 `json:"direct_scans"`
}
