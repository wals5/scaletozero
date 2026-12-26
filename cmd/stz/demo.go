package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"github.com/wals5/scaletozero/internal/api"
	"github.com/wals5/scaletozero/internal/jobs"
)

func demo() (err error) {
	bin, err := executable()
	if err != nil {
		return err
	}
	dir, err := os.MkdirTemp("", "stz-demo-*")
	if err != nil {
		return err
	}
	defer os.RemoveAll(dir)
	if err = os.Mkdir(filepath.Join(dir, "inputs"), 0755); err != nil {
		return err
	}
	const input = "inputs/hello.txt"
	if err = os.WriteFile(filepath.Join(dir, input), []byte("hello compute\n"), 0600); err != nil {
		return err
	}
	controller, err := start(bin, []string{"--listen=127.0.0.1:0", "--db=" + filepath.Join(dir, "queue.db"), "--adapter=command", "--command-root=" + dir, "--idle-timeout=1s", "--max-workers=1", "--", "tr", "a-z", "A-Z"}, os.Stderr)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, controller.stop()) }()
	c := newClient(controller.URL, false)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	var previous string
	for _, id := range []string{"hello", "wake"} {
		if err = c.submit("submit", input, id, true, 10*time.Second); err != nil {
			return err
		}
		var j jobs.Job
		if _, err = c.request(ctx, "GET", "/jobs/"+id, nil, &j); err != nil {
			return err
		}
		out, err := os.ReadFile(filepath.Join(dir, j.Result.Output))
		if err != nil {
			return err
		}
		if j.Worker == previous || string(out) != "HELLO COMPUTE\n" {
			return errors.New("unexpected worker or demo output")
		}
		fmt.Printf("Read output: %s", out)
		previous = j.Worker
		for {
			var p api.Pool
			if _, err = c.request(ctx, "GET", "/pool", nil, &p); err != nil {
				return err
			}
			if p.Workers == 0 && p.Queued == 0 && p.Running == 0 {
				break
			}
			time.Sleep(100 * time.Millisecond)
		}
		fmt.Println("Scaled to zero")
	}
	fmt.Println("Verified two independent command workers. Demo files will be removed.")
	return nil
}
