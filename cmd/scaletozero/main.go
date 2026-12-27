// scaletozero runs the API and reconciler for one managed worker pool.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"
	"time"

	"github.com/wals5/scaletozero/internal/api"
	"github.com/wals5/scaletozero/internal/endpoint"
	"github.com/wals5/scaletozero/internal/guestimage"
	"github.com/wals5/scaletozero/internal/jobs"
	"github.com/wals5/scaletozero/internal/pool"
	"github.com/wals5/scaletozero/internal/proxy"
	"github.com/wals5/scaletozero/internal/runtime"
	"github.com/wals5/scaletozero/internal/vmapi"
	"github.com/wals5/scaletozero/internal/workerclient"
)

func main() {
	args, err := loadArgs(os.Args[1:])
	if errors.Is(err, flag.ErrHelp) {
		return
	}
	if err != nil {
		log.Fatal(err)
	}
	c, err := parse(args)
	if errors.Is(err, flag.ErrHelp) {
		return
	}
	if err != nil {
		log.Fatal(err)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := start(ctx, c); err != nil {
		log.Fatal(err)
	}
}

// Packaging happens once before the pool starts. Keep the artifact alive
// for later wakes, then release it with the controller.
func start(ctx context.Context, c config) error {
	if c.vmImage != "" {
		dir, err := os.MkdirTemp("", "stz-guest-*")
		if err != nil {
			return err
		}
		defer os.RemoveAll(dir)
		c.vm.local.Initrd = filepath.Join(dir, "guest.cpio.gz")
		if err := guestimage.Build(c.vmImage, c.vm.local.Initrd); err != nil {
			return fmt.Errorf("prepare VM image: %w", err)
		}
	}
	if c.check {
		return check(c)
	}
	return run(ctx, c)
}

func run(ctx context.Context, c config) error {
	ln, err := net.Listen("tcp", c.listen)
	if err != nil {
		return err
	}
	defer ln.Close()
	return serve(ctx, c, ln)
}

func serve(ctx context.Context, c config, ln net.Listener) (err error) {
	if err = c.prepare(); err != nil {
		return err
	}
	rt, err := c.provisioner()
	if err != nil {
		return err
	}
	if closer, ok := rt.(io.Closer); ok {
		defer func() { err = errors.Join(err, closer.Close()) }()
	}
	// Check retained workers before opening the queue and recovering leases.
	if err := c.checkInventory(ctx, rt); err != nil {
		return err
	}
	// Leave room for the supervisor to report an engine deadline.
	workerTimeout := c.workTimeout + 10*time.Second
	workers := workerclient.New(c.workerToken, workerTimeout)
	var store *jobs.Store
	var controller *pool.Controller
	var routes []func(*http.ServeMux)
	if control, ok := rt.(vmapi.Control); ok {
		routes = append(routes, vmapi.Routes(control))
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	info := api.Info{Name: c.name, Runtime: c.runtime, Adapter: c.adapter, Revision: c.revision, MaxWorkers: c.policy.MaxWorkers, WarmPool: c.policy.WarmWorkers}
	servers := map[net.Listener]*http.Server{}
	if c.adapter == "service" {
		app, err := net.Listen("tcp", c.service.listen)
		if err != nil {
			return fmt.Errorf("bind application endpoint: %w", err)
		}
		defer app.Close()
		m := endpoint.New(c.service.maxPending, c.service.wait)
		controller, err = pool.NewService(m, rt, workers, c.policy, c.interval)
		if err != nil {
			return err
		}
		info.Endpoint = applicationURL(app.Addr().String())
		servers[app] = &http.Server{Handler: proxy.New(m, c.workerToken, workerTimeout), ReadHeaderTimeout: 10 * time.Second, IdleTimeout: time.Minute}
	} else {
		store, err = jobs.OpenBound(c.db, c.maxAttempts, c.revision, c.adopt)
		if err != nil {
			return err
		}
		defer func() { err = errors.Join(err, store.Close()) }()
		controller, err = pool.New(store, rt, workers, c.policy, c.interval)
		if err != nil {
			return err
		}
		if c.adapter == "http" {
			routes = append(routes, api.Recovery(controller.Snapshot, rt.List, workers.ConfirmIdle))
		}
	}
	servers[ln] = &http.Server{
		Handler:           api.WithInfo(store, controller.Snapshot, info, c.apiToken, routes...),
		ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 10 * time.Second,
		WriteTimeout: 15 * time.Second, IdleTimeout: time.Minute, MaxHeaderBytes: 16 << 10,
	}
	served := make(chan error, len(servers))
	for listener, server := range servers {
		server.BaseContext = func(net.Listener) context.Context { return ctx }
		go func() { served <- server.Serve(listener); cancel() }()
	}
	fmt.Println("http://" + ln.Addr().String())
	err = controller.Run(ctx)
	cancel()
	shutdown, stop := context.WithTimeout(context.Background(), 5*time.Second)
	defer stop()
	for _, server := range servers {
		if e := server.Shutdown(shutdown); e != nil {
			err = errors.Join(err, e, server.Close())
		}
	}
	for range servers {
		if e := <-served; !errors.Is(e, http.ErrServerClosed) {
			err = errors.Join(err, e)
		}
	}
	return err
}

func applicationURL(addr string) string {
	host, port, _ := net.SplitHostPort(addr)
	if host == "::" || host == "0.0.0.0" {
		addr = net.JoinHostPort("127.0.0.1", port)
	}
	return "http://" + addr
}

func (c config) checkInventory(ctx context.Context, rt runtime.Runtime) error {
	if c.runtime != "kubernetes" {
		return nil
	}
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	if _, err := rt.List(ctx); err != nil {
		return fmt.Errorf("Kubernetes inventory: %w", err)
	}
	return nil
}

func check(c config) error {
	if err := c.prepare(); err != nil {
		return err
	}
	rt, err := c.provisioner()
	if err != nil {
		return err
	}
	err = c.checkInventory(context.Background(), rt)
	if closer, ok := rt.(io.Closer); ok {
		err = errors.Join(err, closer.Close())
	}
	if err != nil {
		return err
	}
	api, err := net.Listen("tcp", c.listen)
	if err != nil {
		return fmt.Errorf("management endpoint: %w", err)
	}
	defer api.Close()
	if c.adapter == "service" {
		app, err := net.Listen("tcp", c.service.listen)
		if err != nil {
			return fmt.Errorf("application endpoint: %w", err)
		}
		defer app.Close()
		if c.runtime == "local" && c.service.port != 0 {
			engine, err := net.Listen("tcp", fmt.Sprintf("127.0.0.1:%d", c.service.port))
			if err != nil {
				return fmt.Errorf("engine endpoint: %w", err)
			}
			engine.Close()
		}
		fmt.Printf("OK  %s  runtime=%s  adapter=service  endpoint=%s  probe=%s\n", c.name, c.runtime, c.service.listen, c.service.probe)
		return nil
	}
	if c.adapter == "http" && c.drainPath == "" {
		fmt.Fprintln(os.Stderr, "Note: HTTP jobs need a drain hook or the X-Stz-Drain readiness header to recover automatically after an uncertain response.")
	}
	if err = jobs.CheckRevision(c.db, c.revision, c.adopt); err != nil {
		return err
	}
	fmt.Printf("OK  %s  runtime=%s  adapter=%s  revision=%s  database=%s\n", c.name, c.runtime, c.adapter, c.revision, c.db)
	return nil
}
