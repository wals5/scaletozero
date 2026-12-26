package protocol

import (
	"io/fs"
	"regexp"
	"strings"
)

var (
	idPattern      = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_-]{0,63}$`)
	attemptPattern = regexp.MustCompile(`^[a-f0-9]{24}$`)
	keyPattern     = regexp.MustCompile(`^inputs/[a-zA-Z0-9_./=+-]+$`)
)

func ValidID(id string) bool { return idPattern.MatchString(id) }

// ValidInput restricts the API to relative, immutable input keys in one namespace.
func ValidInput(key string) bool {
	return len(key) <= 1024 && strings.HasPrefix(key, "inputs/") && fs.ValidPath(key) && keyPattern.MatchString(key)
}

func OutputKey(id, attempt string) string { return "results/" + id + "/" + attempt + "/data" }

func (t Task) Valid() bool {
	return ValidID(t.ID) && attemptPattern.MatchString(t.Attempt) && ValidInput(t.Input) && t.Output == OutputKey(t.ID, t.Attempt)
}
