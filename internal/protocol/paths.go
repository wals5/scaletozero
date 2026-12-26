package protocol

import (
	"fmt"
	"net/url"
	"strings"
)

// ValidatePaths checks the controller's engine endpoints before provisioning.
// The supervisor supplies the scheme and authority. Only drain is optional.
func ValidatePaths(ready, work, drain string) error {
	paths := []string{ready, work}
	if drain != "" {
		paths = append(paths, drain)
	}
	for _, p := range paths {
		u, err := url.ParseRequestURI(p)
		if err != nil || !strings.HasPrefix(p, "/") || strings.HasPrefix(p, "//") || u.Path != p || u.EscapedPath() != p {
			return fmt.Errorf("invalid engine path %q", p)
		}
	}
	return nil
}
