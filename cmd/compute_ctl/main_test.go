package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"os/signal"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/wals5/scaletozero/internal/localruntime"
	"github.com/wals5/scaletozero/internal/protocol"
	"github.com/wals5/scaletozero/internal/runtime"
	"github.com/wals5/scaletozero/internal/workerclient"
)

// Exercise the real CLI, a child HTTP engine, and its process group using
// separate invocations of this test binary. No installed engine is needed.
func TestMain(m *testing.M) {
	if len(os.Args) > 1 {
		if strings.HasPrefix(os.Args[1], "--id=") {
			// localruntime starts this executable with the same flags as compute_ctl.
			if _, ok := os.LookupEnv("STZ_API_TOKEN"); ok {
				os.Exit(24)
			}
			main()
			return
		}
		switch os.Args[1] {
		case commandChild:
			main()
			return
		case "service":
			serveNative()
			return
		case "filter":
			filter(os.Args[2])
			return
		case "ctl":
			os.Args = os.Args[1:]
			main()
			return
		case "peer":
			sig := make(chan os.Signal, 1)
			signal.Notify(sig, syscall.SIGTERM)
			fmt.Println("ready")
			<-sig
			return
		case "engine":
			engine(os.Args[2])
			return
		}
	}
	os.Exit(m.Run())
}

func engine(mode string) {
	if _, set := os.LookupEnv(protocol.TokenEnv); set || os.Args[3] != "$literal arg" {
		os.Exit(20)
	}
	addr := os.Getenv("STZ_ENGINE_ADDR")
	if strings.HasSuffix(addr, ":0") || !strings.HasPrefix(addr, "127.0.0.1:") {
		os.Exit(21)
	}
	if mode == "exit" {
		os.Exit(17)
	}

	sig := make(chan os.Signal, 1)
	signal.Notify(sig, syscall.SIGTERM)
	var peer *exec.Cmd
	if mode == "group" {
		peer = exec.Command(os.Args[0], "peer")
		p, err := peer.StdoutPipe()
		if err != nil || peer.Start() != nil || !bufio.NewScanner(p).Scan() {
			os.Exit(22)
		}
	}
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		panic(err)
	}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /ready", func(http.ResponseWriter, *http.Request) {})
	mux.HandleFunc("POST /work", func(rw http.ResponseWriter, r *http.Request) {
		var task protocol.Task
		if json.NewDecoder(r.Body).Decode(&task) != nil {
			rw.WriteHeader(400)
			return
		}
		res, err := http.Get(mode) // The test controls task completion via this barrier.
		if err != nil {
			rw.WriteHeader(500)
			return
		}
		res.Body.Close()
		_ = json.NewEncoder(rw).Encode(protocol.Result{Output: task.Output, Bytes: 12})
	})
	go func() { panic(http.Serve(ln, mux)) }()
	<-sig
	if mode == "ignore" {
		select {}
	}
	if peer != nil && peer.Wait() != nil {
		os.Exit(23)
	}
}

type process struct {
	url string
	cmd *exec.Cmd
}

func start(t *testing.T, mode string, flags ...string) *process {
	t.Helper()
	return startWorker(t, mode, []string{os.Args[0], "engine", mode, "$literal arg"}, flags...)
}

func startWorker(t *testing.T, mode string, argv []string, flags ...string) *process {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	grace := "3s"
	if mode == "ignore" {
		grace = "200ms"
	}
	args := append([]string{"ctl", "--id=w1", "--slots=1", "--shutdown-timeout=" + grace}, flags...)
	cmd := exec.CommandContext(ctx, os.Args[0], append(append(args, "--"), argv...)...)
	cmd.Env = append(os.Environ(), protocol.TokenEnv+"=test-only", "STZ_ENGINE_ADDR=invalid", "GORACE=atexit_sleep_ms=0")
	cmd.Stderr = os.Stderr
	p, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		cancel()
		if cmd.ProcessState == nil {
			_ = cmd.Wait()
		}
	})
	line, err := bufio.NewReader(p).ReadString('\n')
	if err != nil || !strings.HasPrefix(line, "http://127.0.0.1:") {
		t.Fatalf("invalid management listener %q: %v", line, err)
	}
	c := &process{strings.TrimSpace(line), cmd}
	if mode != "exit" {
		c.waitFor(t, protocol.Ready)
	}
	return c
}

func (p *process) call(path string) (int, protocol.Phase) {
	method := "POST"
	var body io.Reader
	switch path {
	case "/status":
		method = "GET"
	case "/work":
		attempt := protocol.NewID()
		b, _ := json.Marshal(protocol.Task{ID: "job", Attempt: attempt, Input: "inputs/a", Output: protocol.OutputKey("job", attempt)})
		body = bytes.NewReader(b)
	}
	req, err := http.NewRequest(method, p.url+path, body)
	if err != nil {
		return 0, ""
	}
	req.Header.Set(protocol.WorkerIDHeader, "w1")
	req.Header.Set("Authorization", "Bearer test-only")
	res, err := (&http.Client{Timeout: 5 * time.Second}).Do(req)
	if err != nil {
		return 0, ""
	}
	defer res.Body.Close()
	var status protocol.Status
	if path == "/status" {
		_ = json.NewDecoder(res.Body).Decode(&status)
	}
	return res.StatusCode, status.Phase
}

func (p *process) waitFor(t *testing.T, phase protocol.Phase) {
	t.Helper()
	for end := time.Now().Add(4 * time.Second); time.Now().Before(end); time.Sleep(10 * time.Millisecond) {
		if code, got := p.call("/status"); code == 200 && got == phase {
			return
		}
	}
	t.Fatalf("worker did not reach %s", phase)
}

func (p *process) assertExit(t *testing.T, code int) {
	t.Helper()
	err := p.cmd.Wait()
	if got := p.cmd.ProcessState.ExitCode(); got != code {
		t.Fatalf("exit %d, want %d (%v)", got, code, err)
	}
}

func TestManagedStop(t *testing.T) {
	p := start(t, "group")
	if got, _ := p.call("/drain"); got != 204 {
		t.Fatalf("drain: %d", got)
	}
	if got, _ := p.call("/terminate"); got != 202 {
		t.Fatalf("terminate: %d", got)
	}
	p.assertExit(t, 0) // The engine only exits normally after its peer receives SIGTERM.
}

func TestSignalDuringWork(t *testing.T) {
	entered, release := make(chan struct{}), make(chan struct{})
	barrier := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
		close(entered)
		select {
		case <-release:
		case <-r.Context().Done():
			t.Error("interrupted active task")
		}
	}))
	defer barrier.Close()
	p := start(t, barrier.URL)
	result := make(chan int, 1)
	go func() { code, _ := p.call("/work"); result <- code }()
	select {
	case <-entered:
	case <-time.After(3 * time.Second):
		t.Fatal("task did not start")
	}
	if err := p.cmd.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatal(err)
	}
	p.waitFor(t, protocol.Draining)
	close(release)
	if code := <-result; code != 200 {
		t.Fatalf("lost result: %d", code)
	}
	p.assertExit(t, 0)
}

func TestExitCodes(t *testing.T) {
	start(t, "exit").assertExit(t, 17)
	p := start(t, "ignore")
	if err := p.cmd.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatal(err)
	}
	p.assertExit(t, 1)
}

// Exercise the real controller client, local runtime, CLI and child in one run.
func TestLocalRuntime(t *testing.T) {
	t.Setenv("STZ_API_TOKEN", "must-not-reach-worker")
	t.Setenv(protocol.TokenEnv, "overridden-by-runtime")
	t.Setenv("GORACE", "atexit_sleep_ms=0")
	barrier := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	defer barrier.Close()
	cfg := []string{"--listen=127.0.0.1:0", "--slots=2", "--", os.Args[0], "engine", barrier.URL, "$literal arg"}
	rt, err := localruntime.New(os.Args[0], cfg, "test-only")
	if err != nil {
		t.Fatal(err)
	}
	defer rt.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	client := workerclient.New("test-only", time.Second)
	w, err := rt.Create(ctx, "w1")
	if err != nil {
		t.Fatal(err)
	}
	if retry, err := rt.Create(ctx, "w1"); err != nil || retry != w {
		t.Fatalf("duplicate launch: %+v, %v", retry, err)
	}
	p := &process{url: w.URL}
	p.waitFor(t, protocol.Ready)
	if s, err := client.Status(ctx, w); err != nil || s.Phase != protocol.Ready || s.Slots != 2 {
		t.Fatalf("status %+v: %v", s, err)
	}
	attempt := protocol.NewID()
	task := protocol.Task{ID: "job", Attempt: attempt, Input: "inputs/a", Output: protocol.OutputKey("job", attempt)}
	if result, err := client.Work(ctx, w, task); err != nil || result.Bytes != 12 {
		t.Fatalf("work %+v: %v", result, err)
	}
	if err := client.Drain(ctx, w); err != nil {
		t.Fatal(err)
	}
	if err := client.Terminate(ctx, w); err != nil {
		t.Fatal(err)
	}
	for {
		live, err := rt.List(ctx)
		if err != nil || len(live) != 1 {
			t.Fatalf("inventory %+v: %v", live, err)
		}
		if live[0].Exited {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if err := rt.Delete(ctx, w); err != nil {
		t.Fatal(err)
	}
	replacement, err := rt.Create(ctx, w.ID)
	if err != nil || replacement.UID == w.UID {
		t.Fatalf("replacement %+v: %v", replacement, err)
	}
	if rt.Delete(ctx, w) == nil {
		t.Fatal("stale UID accepted")
	}
	p.url = replacement.URL
	p.waitFor(t, protocol.Ready)
	// Closing the controller's pipe must stop and reap the replacement.
	if err := rt.Close(); err != nil {
		t.Fatal(err)
	}
	if live, err := rt.List(ctx); err != nil || len(live) != 0 {
		t.Fatalf("remaining workers: %+v, %v", live, err)
	}
	if _, err := rt.Create(ctx, "w2"); err == nil {
		t.Fatal("started after shutdown")
	}
}

// The engine starts once and sees the same argv before and after assignment.
func TestTemplateProcess(t *testing.T) {
	barrier := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	defer barrier.Close()
	p := start(t, barrier.URL, "--template")
	client := workerclient.New("test-only", 3*time.Second)
	w := runtime.Instance{ID: "w1", URL: p.url}
	s, err := client.Status(t.Context(), w)
	if err != nil || s.Phase != protocol.Ready || !s.AdmissionBlocked || s.Active == nil || *s.Active != 0 || s.Admissions != 0 {
		t.Fatalf("unassigned worker: %+v %v", s, err)
	}
	if code, _ := p.call("/work"); code != 409 {
		t.Fatalf("accepted work before assignment: %d", code)
	}
	req, err := http.NewRequestWithContext(t.Context(), "POST", p.url+"/bind", strings.NewReader(`{"id":"assigned"}`))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer test-only")
	req.Header.Set(protocol.WorkerIDHeader, w.ID)
	res, err := (&http.Client{Timeout: 3 * time.Second}).Do(req)
	if err != nil {
		t.Fatal(err)
	}
	res.Body.Close()
	if res.StatusCode != 204 {
		t.Fatal("assignment:", res.Status)
	}
	if code, _ := p.call("/status"); code != 409 {
		t.Fatal("template identity still accepted:", code)
	}
	w.ID = "assigned"
	attempt := protocol.NewID()
	task := protocol.Task{ID: "job", Attempt: attempt, Input: "inputs/a", Output: protocol.OutputKey("job", attempt)}
	if got, err := client.Work(t.Context(), w, task); err != nil || got.Bytes != 12 {
		t.Fatalf("work after assignment: %+v %v", got, err)
	}
	if err := client.Drain(t.Context(), w); err != nil {
		t.Fatal(err)
	}
	if err := client.Terminate(t.Context(), w); err != nil {
		t.Fatal(err)
	}
	p.assertExit(t, 0)
}
