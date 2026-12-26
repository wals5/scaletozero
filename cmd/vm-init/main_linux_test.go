package main

import (
	"encoding/json"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/wals5/scaletozero/internal/vm/guest"
)

func TestDescriptorLinks(t *testing.T) {
	dir := t.TempDir()
	if err := descriptorLinks(dir); err != nil {
		t.Fatal(err)
	}
	for name, want := range map[string]string{
		"fd": "/proc/self/fd", "stdin": "fd/0", "stdout": "fd/1", "stderr": "fd/2",
	} {
		if got, err := os.Readlink(filepath.Join(dir, name)); err != nil || got != want {
			t.Errorf("link %s = %q, %v, want %q", name, got, err, want)
		}
	}
	if err := descriptorLinks(dir); !os.IsExist(err) {
		t.Fatalf("expected duplicate descriptor link error, got %v", err)
	}
}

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

func TestApplyImage(t *testing.T) {
	cfg := guest.Config{ID: "guest", Token: "private", Args: []string{"--", "python3", "app.py"}, Env: []string{"APP_MODE=override"}}
	cmd := supervisorCommand(cfg)
	workdir := t.TempDir()
	path := filepath.Join(workdir, "image.json")
	if err := applyImage(cmd, path); err != nil || cmd.Dir != "" {
		t.Fatalf("plain guest: %v", err)
	}
	data, err := json.Marshal(map[string]any{"env": []string{"APP_MODE=default", "PATH=/opt/bin"}, "workdir": workdir})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, data, 0600); err != nil {
		t.Fatal(err)
	}
	if err := applyImage(cmd, path); err != nil {
		t.Fatal(err)
	}
	env := cmd.Environ()
	if cmd.Dir != workdir || !slices.Contains(env, "PATH=/opt/bin") || !slices.Contains(env, "APP_MODE=override") ||
		slices.Contains(env, "APP_MODE=default") || !slices.Equal(cmd.Args, []string{"/compute_ctl", "--id=guest", "--", "python3", "app.py"}) {
		t.Fatal("image defaults changed worker argv or ignored runtime overrides")
	}
	for _, bad := range []string{"{", `{"workdir":"relative"}`, `{"workdir":"/not-an-image-directory"}`} {
		if err := os.WriteFile(path, []byte(bad), 0600); err != nil {
			t.Fatal(err)
		}
		if err := applyImage(cmd, path); err == nil {
			t.Fatal("accepted malformed image defaults")
		}
	}
}
