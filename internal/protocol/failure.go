package protocol

import "strings"

// FailureDetail recognizes stable engine errors across the supervisor and
// controller. Arbitrary HTTP bodies are not part of the worker protocol.
func FailureDetail(body []byte) string {
	reason := strings.TrimSpace(string(body))
	switch reason {
	case "input not found", "cannot open input", "unsupported object size", "processing failed", "task canceled", "output already exists", "cannot create output",
		"worker not ready", "worker unavailable", "invalid engine response", "engine task timed out", "asynchronous engine response requires a synchronous adapter", "engine connection lost":
		return reason
	}
	return ""
}
