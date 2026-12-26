package protocol

import (
	"errors"
	"strings"
)

// ServiceHeader marks data-plane requests to the supervisor. Authorization
// and the original HTTP request target belong to the application.
const ServiceHeader = "X-Stz-Service-Token"

func ValidateProbe(kind string, argv []string) error {
	switch kind {
	case "http", "tcp":
		if len(argv) != 0 {
			return errors.New("probe-exec requires an exec probe")
		}
	case "exec":
		if len(argv) == 0 || strings.TrimSpace(argv[0]) == "" {
			return errors.New("exec readiness requires a command")
		}
		for _, arg := range argv {
			if strings.ContainsRune(arg, 0) {
				return errors.New("invalid NUL byte in probe command")
			}
		}
	default:
		return errors.New("readiness probe must be http, tcp or exec")
	}
	return nil
}
