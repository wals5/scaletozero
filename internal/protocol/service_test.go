package protocol

import "testing"

func TestProbeSettings(t *testing.T) {
	for _, tt := range []struct {
		kind string
		args []string
		ok   bool
	}{
		{"http", nil, true}, {"tcp", nil, true}, {"exec", []string{"test", "-f", "file"}, true},
		{"tcp", []string{"test"}, false}, {"exec", nil, false}, {"exec", []string{""}, false},
		{"exec", []string{"command", "bad\x00"}, false}, {"unknown", nil, false},
	} {
		if err := ValidateProbe(tt.kind, tt.args); (err == nil) != tt.ok {
			t.Errorf("%+v: %v", tt, err)
		}
	}
}
