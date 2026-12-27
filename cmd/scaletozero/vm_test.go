//go:build vmtest

package main

import (
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/wals5/scaletozero/internal/jobs"
	"github.com/wals5/scaletozero/internal/protocol"
	"github.com/wals5/scaletozero/internal/vmruntime"
)

// vmController drives the production HTTP server against a real guest. Tests
// can pause one object read at the server without slowing later attempts.
type vmController struct {
	t       *testing.T
	ctx     context.Context
	url     string
	timeout time.Duration
	readAt  chan time.Time
	started chan struct{}
	release func()
	reads   atomic.Int32
	uploads sync.Map
}

func startVMController(t *testing.T, holdRead int32, flags ...string) *vmController {
	t.Helper()
	api := &vmController{t: t}
	api.startWithStore(holdRead, flags...)
	return api
}

func (api *vmController) startWithStore(holdRead int32, flags ...string) {
	t := api.t
	t.Helper()
	gate := make(chan struct{})
	api.started = make(chan struct{})
	api.release = sync.OnceFunc(func() { close(gate) })
	store := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("ETag", `"example"`)
		switch {
		case r.Method == "GET" && r.URL.Path == "/vm-tests/inputs/example":
			select {
			case api.readAt <- time.Now():
			default:
			}
			if api.reads.Add(1) == holdRead {
				close(api.started)
				select {
				case <-gate:
				case <-r.Context().Done():
					return
				}
			}
			w.Header().Set("Last-Modified", time.Now().UTC().Format(http.TimeFormat))
			io.WriteString(w, "test")
		case r.Method == "PUT" && strings.HasPrefix(r.URL.Path, "/vm-tests/results/"):
			var reader io.Reader = r.Body
			if r.Header.Get("X-Amz-Decoded-Content-Length") != "" {
				reader = httputil.NewChunkedReader(r.Body)
			}
			b, err := io.ReadAll(reader)
			if err != nil || string(b) != "TEST" {
				t.Errorf("output %q %v", b, err)
			}
			if _, exists := api.uploads.LoadOrStore(strings.TrimPrefix(r.URL.Path, "/vm-tests/"), true); exists || r.Header.Get("If-None-Match") != "*" {
				t.Errorf("unconditional or duplicate write to %s", r.URL.Path)
			}
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(store.Close)
	t.Cleanup(api.release)
	t.Setenv("STZ_S3_ENDPOINT", strings.Replace(store.URL, "127.0.0.1", "10.0.2.2", 1))
	t.Setenv("STZ_S3_BUCKET", "vm-tests")
	t.Setenv("AWS_ACCESS_KEY_ID", "fixture")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "fixture-secret")
	api.start("/object-worker", "STZ_S3_ENDPOINT,STZ_S3_BUCKET,AWS_ACCESS_KEY_ID,AWS_SECRET_ACCESS_KEY", flags...)
}

func (api *vmController) start(engine, env string, flags ...string) {
	api.t.Helper()
	api.startCommand([]string{engine}, env, flags...)
}

func (api *vmController) startCommand(command []string, env string, flags ...string) {
	t := api.t
	t.Helper()
	t.Setenv("STZ_API_TOKEN", "api")
	t.Setenv("STZ_WORKER_TOKEN", "")
	accel := os.Getenv("STZ_TEST_ACCEL")
	if accel == "" {
		accel = "tcg"
	}
	qemu := os.Getenv("STZ_TEST_QEMU")
	if qemu == "" {
		qemu = "qemu-system-x86_64"
	}
	args := []string{"--interval=100ms", "--idle-timeout=1500ms", "--runtime=vm",
		"--vm-qemu=" + qemu, "--vm-env=" + env}
	if !slices.Contains(flags, "--adapter=service") {
		args = append(args, "--db="+filepath.Join(t.TempDir(), "jobs.db"))
	}
	remote := false
	for _, f := range flags {
		if strings.HasPrefix(f, "--vm-hosts=") {
			remote = true
		}
	}
	if remote {
		args = append(args, "--engine-revision=vmtest")
	} else {
		args = append(args, "--vm-kernel=../../bin/vm/bzImage", "--vm-initrd=../../bin/vm/initramfs.cpio.gz", "--vm-accel="+accel)
	}
	args = append(args, flags...)
	args = append(args, "--")
	c, err := parse(append(args, command...))
	if err != nil {
		t.Fatal(err)
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), cmp.Or(api.timeout, 120*time.Second))
	stopped := make(chan error, 1)
	go func() { stopped <- serve(ctx, c, ln) }()
	t.Cleanup(func() {
		cancel()
		if err := <-stopped; err != nil {
			t.Error(err)
		}
	})
	api.ctx, api.url = ctx, "http://"+ln.Addr().String()+"/v1/"
}

func (a *vmController) call(path, body string, want int, out any) error {
	method := "GET"
	if body != "" {
		method = "POST"
	}
	req, err := http.NewRequestWithContext(a.ctx, method, a.url+path, strings.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "Bearer api")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != want {
		data, _ := io.ReadAll(resp.Body)
		return fmt.Errorf("%s: expected %d, got %s %s", path, want, resp.Status, data)
	}
	if out != nil {
		return json.NewDecoder(resp.Body).Decode(out)
	}
	return nil
}

func (a *vmController) request(path, body string, want int, out any) {
	a.t.Helper()
	if err := a.call(path, body, want, out); err != nil {
		a.t.Fatal(err)
	}
}

func (a *vmController) list() []vmruntime.Info {
	a.t.Helper()
	var vms []vmruntime.Info
	a.request("vms", "", 200, &vms)
	return vms
}

func (a *vmController) onlyVM() vmruntime.Info {
	a.t.Helper()
	vms := a.list()
	if len(vms) != 1 {
		a.t.Fatalf("expected one VM, got %+v", vms)
	}
	return vms[0]
}

func (a *vmController) submit(id string, want int) jobs.Job {
	a.t.Helper()
	var j jobs.Job
	a.request("jobs", fmt.Sprintf(`{"id":%q,"input":"inputs/example"}`, id), want, &j)
	return j
}

func (a *vmController) waitResult(id string, attempts int) jobs.Job {
	a.t.Helper()
	return a.pollResult(id, attempts, 100*time.Millisecond)
}

func (a *vmController) pollResult(id string, attempts int, interval time.Duration) jobs.Job {
	a.t.Helper()
	for {
		var j jobs.Job
		a.request("jobs/"+id, "", 200, &j)
		if j.State == jobs.Succeeded {
			if j.Result == nil || j.Result.Bytes != 4 || j.Attempts != attempts || j.Result.Output != protocol.OutputKey(id, j.Attempt) {
				a.t.Fatal(j)
			}
			if _, ok := a.uploads.Load(j.Result.Output); !ok {
				a.t.Fatal("missing committed output", j)
			}
			return j
		}
		if j.State == jobs.Failed {
			a.t.Fatal(j)
		}
		time.Sleep(interval)
	}
}

func (a *vmController) waitZero() {
	a.t.Helper()
	for len(a.list()) > 0 {
		time.Sleep(100 * time.Millisecond)
	}
}

func checkForwardClosed(t *testing.T, vm vmruntime.Info) {
	t.Helper()
	addr := vm.Forwards[8080]
	if addr == "" {
		t.Fatal("missing forward")
	}
	if conn, err := net.DialTimeout("tcp", addr, time.Second); err == nil {
		conn.Close()
		t.Fatal("forward retained after scale to zero")
	}
}

func TestVMControllerWake(t *testing.T) {
	api := startVMController(t, 0, "--vm-ports=8080")
	if len(api.list()) != 0 {
		t.Fatal("unexpected pre-warmed workers")
	}
	var last string
	for _, id := range []string{"a", "b"} {
		api.submit(id, 202)
		job := api.waitResult(id, 1)
		vm := api.onlyVM()
		if vm.ID != job.Worker || vm.UID == last {
			t.Fatal(vm)
		}
		last = vm.UID
		base := "vms/" + vm.ID
		if id == "a" {
			var got vmruntime.Resources
			api.request(base+"/resize", fmt.Sprintf(`{"uid":"%s","cpus":1,"memory_mib":384}`, vm.UID), 200, &got)
			api.request(base+"/resources?uid="+vm.UID, "", 200, &got)
			if got.CPUs != 1 || got.MemoryMiB != 384 {
				t.Fatal(got)
			}
			api.request(base+"/migrate", `{"uid":"stale","target":"local"}`, 409, nil)
		}
		api.waitZero()
		checkForwardClosed(t, vm)
	}
	if api.reads.Load() != 2 {
		t.Fatal(api.reads.Load())
	}
}
