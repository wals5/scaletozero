package main

import (
	"strings"
	"testing"
)

func TestBootConfig(t *testing.T) {
	raw := `{"id":"guest","token":"private","args":["--listen=:9090","--","/engine","--id=app"],"env":["APP_OPT=x=y"]}`
	c, err := parseConfig([]byte(raw))
	if err != nil || c.ID != "guest" || c.Args[2] != "/engine" || c.Env[0] != "APP_OPT=x=y" {
		t.Fatalf("valid config rejected: %v", err)
	}
	for _, bad := range []string{
		"{}", raw + "trailing", strings.Replace(raw, "guest", "bad/id", 1),
		strings.Replace(raw, "private", "a b", 1), strings.Replace(raw, "--listen=:9090", "--id=other", 1),
		strings.Replace(raw, "APP_OPT=x=y", "BAD", 1), strings.Replace(raw, "APP_OPT", "STZ_WORKER_TOKEN", 1),
	} {
		if _, err := parseConfig([]byte(bad)); err == nil || strings.Contains(err.Error(), "private") {
			t.Fatalf("invalid configuration accepted or leaked: %v", err)
		}
	}
}

func TestTemplateCommand(t *testing.T) {
	for _, tc := range []struct{ template, flags string }{
		{"false", "--id=guest --listen=:9090"},
		{"true", "--id=guest --template --listen=:9090"},
	} {
		raw := `{"id":"guest","template":` + tc.template + `,"token":"private","args":["--listen=:9090","--","/engine","--template=false"]}`
		c, err := parseConfig([]byte(raw))
		if err != nil {
			t.Fatal(err)
		}
		got := strings.Join(supervisorCommand(c).Args, " ")
		if got != "/compute_ctl "+tc.flags+" -- /engine --template=false" {
			t.Fatal(got)
		}
		for _, override := range []string{"--template=false", "-template", "--template"} {
			if _, err := parseConfig([]byte(strings.Replace(raw, "--listen=:9090", override, 1))); err == nil {
				t.Fatalf("accepted %s override", override)
			}
		}
	}
}
