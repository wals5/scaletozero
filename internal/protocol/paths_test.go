package protocol

import "testing"

func TestValidatePaths(t *testing.T) {
	for _, hook := range []string{"", "/v2/drain"} {
		if err := ValidatePaths("/health/ready", "/process", hook); err != nil {
			t.Fatal(err)
		}
	}
	for _, bad := range []string{"relative", "//other", "http://other/work", "/work?x=1", "/work#frag", "/a b", "/line\nbreak"} {
		if ValidatePaths(bad, "/work", "") == nil || ValidatePaths("/ready", bad, "") == nil || ValidatePaths("/ready", "/work", bad) == nil {
			t.Errorf("accepted invalid path %q", bad)
		}
	}
	if ValidatePaths("", "/work", "") == nil || ValidatePaths("/ready", "", "") == nil {
		t.Fatal("accepted empty required path")
	}
}
