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
	"syscall"
	"time"

	"github.com/wals5/scaletozero/internal/api"
	"github.com/wals5/scaletozero/internal/jobs"
	"github.com/wals5/scaletozero/internal/pool"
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
	if c.check {
		if err := check(c); err != nil {
			log.Fatal(err)
		}
		return
	}
	if err := run(ctx, c); err != nil {
		log.Fatal(err)
	}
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
	store, err := jobs.OpenBound(c.db, c.maxAttempts, c.revision, c.adopt)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, store.Close()) }()
	// Allow compute_ctl time for the readiness check and the result response.
	workers := workerclient.New(c.workerToken, c.workTimeout+10*time.Second)
	controller, err := pool.New(store, rt, workers, c.policy, c.interval)
	if err != nil {
		return err
	}
	var routes []func(*http.ServeMux)
	if control, ok := rt.(vmapi.Control); ok {
		routes = append(routes, vmapi.Routes(control))
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	server := &http.Server{
		BaseContext:       func(net.Listener) context.Context { return ctx },
		Handler:           api.WithInfo(store, controller.Snapshot, api.Info{Name: c.name, Runtime: c.runtime, Adapter: c.adapter, MaxWorkers: c.policy.MaxWorkers, WarmPool: c.policy.WarmWorkers}, c.apiToken, routes...),
		ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 10 * time.Second,
		WriteTimeout: 15 * time.Second, IdleTimeout: time.Minute, MaxHeaderBytes: 16 << 10,
	}
	served := make(chan error, 1)
	go func() {
		served <- server.Serve(ln)
		cancel()
	}()
	fmt.Println("http://" + ln.Addr().String())
	err = controller.Run(ctx)
	shutdown, stop := context.WithTimeout(context.Background(), 5*time.Second)
	defer stop()
	if e := server.Shutdown(shutdown); e != nil {
		err = errors.Join(err, e, server.Close())
	}
	if e := <-served; !errors.Is(e, http.ErrServerClosed) {
		err = errors.Join(err, e)
	}
	return err
}

func check(c config) error {
	if err := c.prepare(); err != nil {
		return err
	}
	rt, err := c.provisioner()
	if err != nil {
		return err
	}
	if c.runtime == "kubernetes" {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if _, err := rt.List(ctx); err != nil {
			return fmt.Errorf("Kubernetes inventory: %w", err)
		}
	}
	if closer, ok := rt.(io.Closer); ok {
		if err = closer.Close(); err != nil {
			return err
		}
	}
	if err = jobs.CheckRevision(c.db, c.revision, c.adopt); err != nil {
		return err
	}
	fmt.Printf("OK  %s  runtime=%s  adapter=%s  revision=%s  database=%s\n", c.name, c.runtime, c.adapter, c.revision, c.db)
	return nil
}
