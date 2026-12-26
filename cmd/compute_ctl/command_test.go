package main

import (
	"bufio"
	"bytes"
	"context"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/wals5/scaletozero/internal/protocol"
	"github.com/wals5/scaletozero/internal/runtime"
	"github.com/wals5/scaletozero/internal/supervisor"
	"github.com/wals5/scaletozero/internal/workerclient"
)

// A foreground command that knows nothing about the HTTP worker protocol.
func filter(mode string) {
	if os.Getenv(protocol.TokenEnv) != "" || os.Getenv("STZ_API_TOKEN") != "" || os.Args[3] != "$literal arg" {
		os.Exit(22)
	}
	if mode == "block" && os.Getenv("STZ_JOB_ID") == "job" {
		peer := exec.Command(os.Args[0], "peer")
		p, err := peer.StdoutPipe()
		if err != nil || peer.Start() != nil || !bufio.NewScanner(p).Scan() {
			os.Exit(23)
		}
		fmt.Println("partial output")
		if err := os.WriteFile(os.Getenv("PID_FILE"), []byte(fmt.Sprint(os.Getpid())), 0600); err != nil {
			os.Exit(24)
		}
		_ = peer.Wait()
		return
	}
	fmt.Fprintln(os.Stderr, "filter log")
	fmt.Println(os.Getenv("STZ_JOB_ID"), os.Getenv("STZ_ATTEMPT"), os.Getenv("STZ_INPUT"), os.Getenv("STZ_OUTPUT"))
	if _, err := io.Copy(os.Stdout, os.Stdin); err != nil {
		os.Exit(25)
	}
}

func commandFixture(t *testing.T, mode string, flags ...string) (*process, string) {
	t.Helper()
	dir := t.TempDir()
	if err := os.Mkdir(filepath.Join(dir, "inputs"), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "inputs/a"), []byte("abc\x00\n"), 0600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("STZ_API_TOKEN", "not-for-child")
	t.Setenv("STZ_JOB_ID", "overridden")
	t.Setenv("PID_FILE", filepath.Join(dir, "pid"))
	argv := []string{os.Args[0], "filter", mode, "$literal arg"}
	return startWorker(t, mode, argv, append(flags, "--adapter=command", "--command-root="+dir)...), dir
}

func TestCommandWorker(t *testing.T) {
	p, dir := commandFixture(t, "copy")
	client := workerclient.New("test-only", 3*time.Second)
	w := runtime.Instance{ID: "w1", URL: p.url}
	for i := range 2 {
		id, attempt := fmt.Sprintf("job%d", i), protocol.NewID()
		task := protocol.Task{ID: id, Attempt: attempt, Input: "inputs/a", Output: protocol.OutputKey(id, attempt)}
		result, err := client.Work(t.Context(), w, task)
		if err != nil {
			t.Fatal(err)
		}
		want := fmt.Sprintf("%s %s %s %s\nabc\x00\n", id, attempt, task.Input, task.Output)
		got, err := os.ReadFile(filepath.Join(dir, task.Output))
		if err != nil || string(got) != want || result.Bytes != int64(len(want)) || result.Output != task.Output {
			t.Fatalf("output=%q result=%+v err=%v", got, result, err)
		}
	}
	if err := client.Drain(t.Context(), w); err != nil {
		t.Fatal(err)
	}
	if err := client.Terminate(t.Context(), w); err != nil {
		t.Fatal(err)
	}
	p.assertExit(t, 0)
}

func TestCommandTimeout(t *testing.T) {
	for _, shutdown := range []bool{false, true} {
		t.Run(fmt.Sprintf("shutdown=%t", shutdown), func(t *testing.T) {
			flags := []string{"--work-timeout=1500ms"}
			if shutdown {
				flags = []string{"--slots=2", "--work-timeout=1m", "--shutdown-timeout=200ms"}
			}
			p, dir := commandFixture(t, "block", flags...)
			result := make(chan int, 1)
			go func() { code, _ := p.call("/work"); result <- code }()
			var pid int
			for until := time.Now().Add(3 * time.Second); ; {
				b, err := os.ReadFile(filepath.Join(dir, "pid"))
				if err == nil {
					if _, err = fmt.Sscan(string(b), &pid); err == nil && pid > 0 {
						break
					}
				}
				if time.Now().After(until) {
					t.Fatal("foreground command and peer did not start")
				}
				time.Sleep(10 * time.Millisecond)
			}
			if shutdown {
				// Exercise another slot while the first process group is live.
				client := workerclient.New("test-only", 3*time.Second)
				w := runtime.Instance{ID: "w1", URL: p.url}
				attempt := protocol.NewID()
				task := protocol.Task{ID: "other", Attempt: attempt, Input: "inputs/a", Output: protocol.OutputKey("other", attempt)}
				if _, err := client.Work(t.Context(), w, task); err != nil {
					t.Fatal(err)
				}
				if s, err := client.Status(t.Context(), w); err != nil || s.Active == nil || *s.Active != 1 {
					t.Fatal("unrelated slot affected the blocked command", s, err)
				}
				if err := p.cmd.Process.Signal(syscall.SIGTERM); err != nil {
					t.Fatal(err)
				}
				p.assertExit(t, 1)
				if data, err := os.ReadFile(filepath.Join(dir, task.Output)); err != nil || !bytes.HasSuffix(data, []byte("abc\x00\n")) {
					t.Fatal("lost concurrent command result", err)
				}
			} else {
				if code := <-result; code < 500 {
					t.Fatalf("timeout returned HTTP %d", code)
				}
				for until := time.Now().Add(3 * time.Second); ; {
					if code, _ := p.call("/drain"); code == 204 {
						break
					}
					if time.Now().After(until) {
						t.Fatal("failed to drain after timeout")
					}
					time.Sleep(10 * time.Millisecond)
				}
				if code, _ := p.call("/terminate"); code != 202 {
					t.Fatal(code)
				}
				p.assertExit(t, 0)
			}
			if err := syscall.Kill(-pid, 0); err != syscall.ESRCH {
				_ = syscall.Kill(-pid, syscall.SIGKILL)
				t.Fatalf("command group %d not reaped: %v", pid, err)
			}
			if _, err := os.Stat(filepath.Join(dir, "results", "job")); !os.IsNotExist(err) {
				t.Fatal("published incomplete output", err)
			}
		})
	}
}

func TestCommandArguments(t *testing.T) {
	cfg := supervisor.Config{ReadyPath: "/ready", WorkPath: "/work"}
	for _, tc := range []struct {
		adapter, root string
		argv          []string
	}{
		{"unknown", "", nil}, {"command", "", nil}, {"command", "", []string{"/nonexistent-command"}}, {"http", "/tmp", []string{"ok"}},
	} {
		if _, err := engineCommand(&cfg, tc.adapter, tc.root, tc.argv); err == nil {
			t.Fatal("accepted invalid flags", tc)
		}
	}
	cfg.DrainPath = "/custom"
	if _, err := engineCommand(&cfg, "command", "", []string{os.Args[0]}); err == nil {
		t.Fatal("accepted custom drain path")
	}
}

func TestInstallCLI(t *testing.T) {
	dir := t.TempDir()
	t.Setenv("GORACE", "atexit_sleep_ms=0")
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	run := func(args ...string) error {
		return exec.CommandContext(ctx, os.Args[0], append([]string{"ctl"}, args...)...).Run()
	}
	flag := "--install-dir=" + dir
	if run(flag, "--id=worker") == nil || run(flag, "--", "task") == nil || run("--install-dir=") == nil {
		t.Fatal("accepted invalid install invocation")
	}
	for range 2 {
		if err := run(flag); err != nil {
			t.Fatal(err)
		}
	}
	name := filepath.Join(dir, "compute_ctl")
	info, err := os.Stat(name)
	if err != nil || info.Mode().Perm() != 0555 {
		t.Fatal("installed mode", info, err)
	}
	expected, err := os.ReadFile(os.Args[0])
	if err != nil {
		t.Fatal(err)
	}
	actual, err := os.ReadFile(name)
	if err != nil || !bytes.Equal(expected, actual) {
		t.Fatal("installed binary mismatch", err)
	}
	if entries, err := os.ReadDir(dir); err != nil || len(entries) != 1 || !strings.HasSuffix(entries[0].Name(), "compute_ctl") {
		t.Fatal("install leftovers", entries, err)
	}
}
