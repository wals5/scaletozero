// object-worker runs a streaming object transform under compute_ctl.
package main

import (
	"context"
	"errors"
	"flag"
	"log"
	"net/http"
	"net/netip"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/wals5/scaletozero/internal/objectworker"
)

func main() {
	root := flag.String("root", "", "existing local object directory (default: use S3)")
	operation := flag.String("operation", "uppercase", "uppercase ASCII or copy")
	delay := flag.Duration("delay", 0, "simulated latency per task")
	flag.Parse()
	if flag.NArg() != 0 {
		log.Fatal("unexpected positional arguments")
	}
	if err := run(os.Getenv("STZ_ENGINE_ADDR"), *root, *operation, *delay); err != nil {
		log.Fatal(err)
	}
}

func run(addr, root, operation string, delay time.Duration) error {
	ap, err := netip.ParseAddrPort(addr)
	if err != nil || !ap.Addr().IsLoopback() || ap.Port() == 0 {
		return errors.New("STZ_ENGINE_ADDR must be a loopback IP:port")
	}
	store, err := openStore(root)
	if err != nil {
		return err
	}
	defer store.Close()
	handler, err := objectworker.NewHandler(store, operation, delay)
	if err != nil {
		return err
	}
	server := &http.Server{Addr: addr, Handler: handler, ReadTimeout: 5 * time.Second, IdleTimeout: time.Minute}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	done := make(chan error, 1)
	go func() { done <- server.ListenAndServe() }()
	select {
	case err := <-done:
		return err
	case <-ctx.Done():
		shutdown, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		return server.Shutdown(shutdown)
	}
}

func openStore(root string) (objectworker.Store, error) {
	if root != "" {
		return objectworker.OpenLocal(root)
	}
	return objectworker.OpenS3(objectworker.S3Config{
		Endpoint:     os.Getenv("STZ_S3_ENDPOINT"),
		Bucket:       os.Getenv("STZ_S3_BUCKET"),
		Region:       os.Getenv("STZ_S3_REGION"),
		AccessKey:    os.Getenv("AWS_ACCESS_KEY_ID"),
		SecretKey:    os.Getenv("AWS_SECRET_ACCESS_KEY"),
		SessionToken: os.Getenv("AWS_SESSION_TOKEN"),
	})
}
