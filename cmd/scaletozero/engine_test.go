package main

import (
	"os"
	"path/filepath"
	"slices"
	"testing"
)

func TestRejectIgnoredFlags(t *testing.T) {
	t.Setenv("STZ_API_TOKEN", "")
	t.Setenv("STZ_WORKER_TOKEN", "test")
	for _, args := range [][]string{
		{"--memory=1Gi"}, {"--image=oops"}, {"--pool=other"}, {"--cpu=2"}, {"--adapter=async"}, {"--command-root=."},
		{"--runtime=kubernetes", "--compute-ctl=/bin/true"}, {"--runtime=vm", "--wrapper-image=no"}, {"--runtime=vm", "--command-root=."},
		{"--runtime=vm", "--vm-hosts=file", "--vm-accel=kvm"}, {"--runtime=vm", "--vm-hosts=file", "--vm-kernel=k"},
		{"--runtime=vm", "--vm-hosts=file", "--vm-initrd=i"}, {"--adapter=command", "--drain-path=/custom"},
	} {
		if _, err := parse(append(args, "--", "/engine")); err == nil {
			t.Errorf("silently ignored %q", args)
		}
	}
}
func TestPrepareAndRevision(t *testing.T) {
	t.Setenv("STZ_API_TOKEN", "")
	t.Setenv("STZ_WORKER_TOKEN", "")
	dir := t.TempDir()
	script := filepath.Join(dir, "script")
	load := func(flags ...string) config {
		t.Helper()
		args := append([]string{"--command-root=" + dir, "--adapter=command"}, flags...)
		c, err := parse(append(args, "--", "/bin/true", "-u", script))
		if err != nil {
			t.Fatal(err)
		}
		if err = c.prepare(); err != nil {
			t.Fatal(err)
		}
		return c
	}
	write := func(contents string) {
		if err := os.WriteFile(script, []byte(contents), 0600); err != nil {
			t.Fatal(err)
		}
	}
	write("original")
	a := load()
	if a.revision == "" || a.revision != load("--slots=2", "--max-workers=7").revision || a.revision == load("--engine-revision=v2").revision {
		t.Fatal("incorrect engine revision")
	}
	write("updated")
	if a.revision == load().revision {
		t.Fatal("missed changed script")
	}
	if args := a.workerArgs(":9090"); !slices.Contains(args, "--adapter=command") || !slices.Contains(args, "--command-root="+dir) {
		t.Fatal(args)
	}
}
func TestPreflightErrors(t *testing.T) {
	t.Setenv("STZ_API_TOKEN", "")
	t.Setenv("STZ_WORKER_TOKEN", "test")
	t.Setenv("STZ_S3_ENDPOINT", "")
	for _, args := range [][]string{
		{"--", "/does-not-exist"}, {"--adapter=command", "--", "/bin/true"}, {"--adapter=command", "--command-root=/bin/true", "--", "/bin/true"},
		{"--runtime=vm", "--vm-hosts=missing", "--", "/cmd"}, {"--runtime=kubernetes", "--image=dummy", "--adapter=command", "--", "/engine"},
	} {
		c, err := parse(args)
		if err != nil {
			t.Fatal(err)
		}
		if err = c.prepare(); err == nil {
			t.Fatal(args)
		}
	}
}

func TestS3ForwardAndPreflight(t *testing.T) {
	t.Setenv("STZ_API_TOKEN", "")
	t.Setenv("STZ_WORKER_TOKEN", "")
	t.Setenv("STZ_S3_ENDPOINT", "http://127.0.0.1:9000")
	t.Setenv("STZ_S3_BUCKET", "example")
	t.Setenv("AWS_ACCESS_KEY_ID", "fixture")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "fixture")
	dir := t.TempDir()
	c, err := parse([]string{"--runtime=vm", "--vm-s3", "--vm-qemu=/bin/false", "--vm-kernel=../../go.mod", "--vm-initrd=../../go.mod", "--vm-accel=tcg", "--db=" + filepath.Join(dir, "q"), "--", "/object-worker"})
	if err != nil {
		t.Fatal(err)
	}
	if err = check(c); err != nil {
		t.Fatal(err)
	}
	t.Setenv("STZ_S3_BUCKET", "")
	if err = check(c); err == nil {
		t.Fatal("ignored missing storage configuration")
	}
	if _, err := os.Stat(c.db); !os.IsNotExist(err) {
		t.Fatal("doctor wrote queue")
	}
}
