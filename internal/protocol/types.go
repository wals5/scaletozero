// Package protocol contains the HTTP wire types shared by the controller,
// compute_ctl and synchronous engines. Only object references travel here.
package protocol

import "errors"

// ErrRejected marks a permanent task error reported by the engine.
var ErrRejected = errors.New("worker rejected task")

const (
	DrainHeader    = "X-Stz-Drain" // Optional synchronous HTTP engine capability on successful readiness probes.
	WorkerIDHeader = "X-Worker-ID"
	TokenEnv       = "STZ_WORKER_TOKEN"
	MaxBody        = 64 << 10
)

type Task struct {
	ID      string `json:"id"`
	Attempt string `json:"attempt"`
	Input   string `json:"input"`
	Output  string `json:"output"`
}

type Result struct {
	Output string `json:"output"`
	Bytes  int64  `json:"bytes"`
}

type Phase string

const (
	Starting    Phase = "Starting"
	Ready       Phase = "Ready"
	Draining    Phase = "Draining"
	Terminating Phase = "Terminating"
	Failed      Phase = "Failed"
)

type Status struct {
	ID               string `json:"id"`
	Phase            Phase  `json:"phase"`
	Active           *int   `json:"active"` // nil represents unknown activity
	Slots            int    `json:"slots"`
	AdmissionBlocked bool   `json:"admission_blocked,omitempty"` // maintenance has paused new requests
	Admissions       uint64 `json:"admissions"`                  // Tasks or service requests accepted since compute_ctl started
}
