package main

import (
	"bufio"
	"context"
	"io"
	"net/http"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/wals5/scaletozero/internal/protocol"
)

func TestServiceCLI(t *testing.T) {
	for _, probe := range []string{"tcp", "http", "exec"} {
		t.Run(probe, func(t *testing.T) {
			flags := []string{"--adapter=service", "--probe=" + probe}
			if probe == "exec" {
				flags = append(flags, `--probe-exec=["/bin/sh","-c","test \"$STZ_ENGINE_ADDR\" = '{host}:{port}'"]`)
			}
			p := startWorker(t, "service", []string{os.Args[0], "service", "{host}", "{port}"}, flags...)
			req, err := http.NewRequest("GET", p.url+"/query", nil)
			if err != nil {
				t.Fatal(err)
			}
			req.Header.Set(protocol.ServiceHeader, "test-only")
			req.Header.Set(protocol.WorkerIDHeader, "w1")
			resp, err := (&http.Client{Timeout: time.Second}).Do(req)
			if err != nil {
				t.Fatal(err)
			}
			body, err := io.ReadAll(resp.Body)
			resp.Body.Close()
			if err != nil || resp.StatusCode != 200 || !strings.HasPrefix(string(body), "127.0.0.1:") {
				t.Fatalf("bad service reply %q: %v", body, err)
			}
			for path, want := range map[string]int{"/work": 409, "/confirm-idle": 409} {
				if code, _ := p.call(path); code != want {
					t.Fatal(path, code)
				}
			}
			if code, _ := p.call("/drain"); code != 204 {
				t.Fatal(code)
			}
			if code, _ := p.call("/terminate"); code != 202 {
				t.Fatal(code)
			}
			p.assertExit(t, 0)
		})
	}
}

func serveNative() {
	addr := os.Args[2] + ":" + os.Args[3]
	if addr != os.Getenv("STZ_ENGINE_ADDR") {
		os.Exit(30)
	}
	if file := os.Getenv("TEST_CHILD_EXIT"); file != "" {
		child := exec.Command("/bin/sh", "-c", `trap 'sleep 0.1; echo done >"$TEST_CHILD_EXIT"; exit 0' TERM; echo ready; while :; do sleep 5; done`)
		out, err := child.StdoutPipe()
		if err != nil || child.Start() != nil || !bufio.NewScanner(out).Scan() {
			os.Exit(32)
		}
	}
	if err := http.ListenAndServe(addr, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		io.WriteString(w, addr)
	})); err != nil {
		os.Exit(31)
	}
}

func TestRejectUnsupportedServiceFlags(t *testing.T) {
	t.Setenv("GORACE", "atexit_sleep_ms=0")
	t.Setenv(protocol.TokenEnv, "test")
	for _, flag := range []string{"--probe=broken", "--probe=exec", "--probe-exec=abc", "--probe-exec=[]", "--drain-path=/drain", "--command-root=.", "--work-path=/custom"} {
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
		err := exec.CommandContext(ctx, os.Args[0], "ctl", "--adapter=service", "--id=test", flag, "--", "true").Run()
		if err == nil || ctx.Err() != nil {
			t.Error("accepted invalid flags", flag, err)
		}
		cancel()
	}
}

func TestServiceChildShutdown(t *testing.T) {
	marker := t.TempDir() + "/child"
	t.Setenv("TEST_CHILD_EXIT", marker)
	p := startWorker(t, "service", []string{os.Args[0], "service", "{host}", "{port}"}, "--adapter=service")
	if code, _ := p.call("/drain"); code != 204 {
		t.Fatal(code)
	}
	if code, _ := p.call("/terminate"); code != 202 {
		t.Fatal(code)
	}
	p.assertExit(t, 0)
	if b, err := os.ReadFile(marker); err != nil || string(b) != "done\n" {
		t.Fatal("child lost shutdown grace", err)
	}
}
