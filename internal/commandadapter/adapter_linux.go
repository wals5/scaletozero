// Package commandadapter presents a foreground stdin/stdout command as a
// synchronous HTTP engine managed by compute_ctl.
package commandadapter

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"net/netip"
	"os"
	"os/exec"
	"sync"
	"time"

	"github.com/wals5/scaletozero/internal/objectworker"
	"golang.org/x/sys/unix"
)

// Run executes in a dedicated child of compute_ctl.
func Run(ctx context.Context, addr, root string, argv []string, timeout time.Duration) error {
	ap, err := netip.ParseAddrPort(addr)
	if err != nil || !ap.Addr().IsLoopback() || ap.Port() == 0 {
		return errors.New("STZ_ENGINE_ADDR must be a loopback IP:port")
	}
	if len(argv) == 0 || timeout <= 0 {
		return errors.New("command and positive work timeout required")
	}
	if _, err := exec.LookPath(argv[0]); err != nil {
		return err
	}
	store, err := openStore(root)
	if err != nil {
		return err
	}
	defer store.Close()
	if err := unix.Prctl(unix.PR_SET_CHILD_SUBREAPER, 1, 0, 0, 0); err != nil {
		return err
	}
	cmd := command{argv: argv, limit: objectworker.MaxObjectSize}
	server := &http.Server{
		Addr: addr, Handler: handler(store, cmd, timeout),
		BaseContext: func(net.Listener) context.Context { return ctx },
		ReadTimeout: 5 * time.Second, IdleTimeout: time.Minute,
	}
	done := make(chan error, 1)
	go func() { done <- server.ListenAndServe() }()
	select {
	case err := <-done:
		return err
	case <-ctx.Done():
		shutdown, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		return server.Shutdown(shutdown)
	}
}

func openStore(root string) (objectworker.Store, error) {
	if root != "" {
		return objectworker.OpenLocal(root)
	}
	return objectworker.OpenS3(objectworker.S3Config{
		Endpoint: os.Getenv("STZ_S3_ENDPOINT"), Bucket: os.Getenv("STZ_S3_BUCKET"),
		Region: os.Getenv("STZ_S3_REGION"), AccessKey: os.Getenv("AWS_ACCESS_KEY_ID"),
		SecretKey: os.Getenv("AWS_SECRET_ACCESS_KEY"), SessionToken: os.Getenv("AWS_SESSION_TOKEN"),
	})
}

// A canceled HTTP call can return to the supervisor before its process group
// exits. Count handlers until input, command, output and cleanup have finished.
func handler(store objectworker.Store, cmd command, timeout time.Duration) http.Handler {
	var mu sync.Mutex
	var fenced bool
	var active int
	work := objectworker.WorkHandler(store, 0, cmd.process)
	mux := http.NewServeMux()
	mux.HandleFunc("GET /ready", func(w http.ResponseWriter, _ *http.Request) {
		mu.Lock()
		blocked := fenced
		mu.Unlock()
		if blocked {
			w.WriteHeader(http.StatusServiceUnavailable)
		}
	})
	mux.HandleFunc("POST /work", func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		if fenced {
			mu.Unlock()
			w.WriteHeader(http.StatusConflict)
			return
		}
		active++
		mu.Unlock()
		defer func() {
			mu.Lock()
			active--
			mu.Unlock()
		}()
		ctx, cancel := context.WithTimeout(r.Context(), timeout)
		defer cancel()
		work(w, r.WithContext(ctx))
	})
	mux.HandleFunc("POST /drain", func(w http.ResponseWriter, _ *http.Request) {
		mu.Lock()
		fenced = true
		count := active
		mu.Unlock()
		if count > 0 {
			w.WriteHeader(http.StatusConflict)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"fenced": true, "active": 0})
	})
	return mux
}
