package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"time"

	"github.com/wals5/scaletozero/internal/api"
	"github.com/wals5/scaletozero/internal/jobs"
)

type client struct {
	base string
	json bool
	http *http.Client
}

func newClient(address string, asJSON bool) *client {
	return &client{address + "/v1", asJSON, &http.Client{Timeout: 10 * time.Second}}
}

func (c *client) request(ctx context.Context, method, path string, body any, out any) (int, error) {
	var r io.Reader
	if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			return 0, err
		}
		r = bytes.NewReader(b)
	}
	req, err := http.NewRequestWithContext(ctx, method, c.base+path, r)
	if err != nil {
		return 0, err
	}
	if token := os.Getenv("STZ_API_TOKEN"); token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	res, err := c.http.Do(req)
	if err != nil {
		return 0, err
	}
	defer res.Body.Close()
	if res.StatusCode/100 != 2 {
		reason, _ := io.ReadAll(io.LimitReader(res.Body, 4096))
		return res.StatusCode, fmt.Errorf("%s %s: %s (%s)", method, path, strings.TrimSpace(string(reason)), res.Status)
	}
	if out == nil {
		return res.StatusCode, nil
	}
	return res.StatusCode, json.NewDecoder(res.Body).Decode(out)
}

func emit(value any) error { return json.NewEncoder(os.Stdout).Encode(value) }

func (c *client) status() error {
	var p api.Pool
	ctx := context.Background()
	if _, err := c.request(ctx, "GET", "/pool", nil, &p); err != nil {
		return err
	}
	var t *struct {
		State string `json:"state"`
		Bytes int64  `json:"bytes,omitempty"`
		Error string `json:"error,omitempty"`
	}
	if p.Runtime == "vm" {
		if _, err := c.request(ctx, "GET", "/template", nil, &t); err != nil {
			return err
		}
	}
	if c.json {
		return emit(struct {
			api.Pool
			Template any `json:"template,omitempty"`
		}{p, t})
	}
	fmt.Printf("%s   %s / %s   revision %s\n", p.Name, p.Runtime, p.Adapter, p.Revision)
	fmt.Printf("Workers  %d/%d   target %d   ready %d   starting %d   draining %d   warm target %d\n", p.Workers, p.MaxWorkers, p.Target, p.Ready, p.Starting, p.Draining, p.WarmPool)
	kind := "Jobs"
	if p.Endpoint != "" {
		fmt.Println("Endpoint", p.Endpoint)
		kind = "Requests"
	}
	fmt.Printf("%-8s %d queued   %d running   %d free slots\n", kind, p.Queued, p.Running, p.AvailableSlots)
	if p.ZeroBlockedReason == "idle_timeout" {
		fmt.Printf("Scale to zero in %s if still idle\n", max(0, time.Until(p.IdleDeadline).Round(100*time.Millisecond)))
	} else if p.ZeroBlockedReason != "" {
		fmt.Println("Scale to zero pending:", p.ZeroBlockedReason)
	}
	if len(p.UnknownWorkers) > 0 {
		fmt.Println("Unknown activity:", strings.Join(p.UnknownWorkers, ", "), "— verify engine completion before using confirm-idle")
	}
	if t != nil {
		fmt.Printf("Snapshot %s   %d bytes   %s\n", t.State, t.Bytes, t.Error)
	}
	if s := blocking(p); s != "" {
		fmt.Println("Waiting  " + s)
	}
	if p.InventoryError != "" {
		fmt.Println("Last good inventory:", p.ObservedAt)
	}
	if p.LastLaunchError != "" {
		fmt.Printf("Last launch failure  %s  %s\n", p.LastLaunchErrorAt.Format(time.RFC3339), p.LastLaunchError)
	}
	return nil
}
func blocking(p api.Pool) string {
	if p.InventoryError != "" {
		return p.InventoryError
	}
	if !p.NextLaunchAt.IsZero() && p.LastLaunchError != "" {
		return fmt.Sprintf("%s, next launch %s", p.LastLaunchError, p.NextLaunchAt.Format(time.RFC3339))
	}
	return p.BlockedReason
}
func (c *client) list(after string, limit int) error {
	var page struct {
		Jobs []jobs.Job `json:"jobs"`
		Next string     `json:"next"`
	}
	if _, err := c.request(context.Background(), "GET", fmt.Sprintf("/jobs?after=%s&limit=%d", after, limit), nil, &page); err != nil {
		return err
	}
	if c.json {
		return emit(page)
	}
	if len(page.Jobs) == 0 {
		fmt.Println("No jobs")
		return nil
	}
	for _, j := range page.Jobs {
		printJob(j)
	}
	if page.Next != "" {
		fmt.Println("More jobs: stz jobs --after", page.Next)
	}
	return nil
}
func (c *client) history(id string, limit int) error {
	var events []jobs.Event
	if _, err := c.request(context.Background(), "GET", fmt.Sprintf("/events?job=%s&limit=%d", id, limit), nil, &events); err != nil {
		return err
	}
	if c.json {
		return emit(events)
	}
	if len(events) == 0 {
		fmt.Println("No retained events")
	}
	for _, e := range events {
		fmt.Printf("%s  %s  %-10s  attempt %d  %s %s\n", e.At.Format(time.RFC3339Nano), e.Job, e.State, e.Attempts, e.Worker, e.Error)
	}
	return nil
}
func printJob(j jobs.Job) {
	fmt.Printf("%-18s  %-10s  attempts %d  %s", j.ID, j.State, j.Attempts, j.Input)
	if j.Result != nil {
		fmt.Printf(" -> %s (%d bytes)", j.Result.Output, j.Result.Bytes)
	}
	if j.Error != "" {
		fmt.Print("  " + j.Error)
	}
	fmt.Println()
}
func (c *client) show(j jobs.Job) error {
	if c.json {
		return emit(j)
	}
	printJob(j)
	if j.Worker != "" {
		fmt.Printf("Worker %s   attempt %s\n", j.Worker, j.Attempt)
	}
	if j.RetryOf != "" {
		fmt.Println("Retry of", j.RetryOf)
	}
	return nil
}
func (c *client) job(verb, id string) error {
	var j jobs.Job
	path, method := "/jobs/"+id, "GET"
	if verb == "cancel" {
		path += "/cancel"
		method = "POST"
	}
	if _, err := c.request(context.Background(), method, path, nil, &j); err != nil {
		return err
	}
	return c.show(j)
}
func (c *client) submit(verb, arg, id string, wait bool, timeout time.Duration) error {
	path := "/jobs"
	body := map[string]string{"id": id}
	if verb == "submit" {
		body["input"] = arg
	} else {
		path += "/" + arg + "/retry"
	}
	var j jobs.Job
	code, err := c.request(context.Background(), "POST", path, body, &j)
	if err != nil {
		return err
	}
	if !c.json {
		if code == 200 {
			fmt.Fprintln(os.Stderr, "Existing job returned. Submit with a new ID to run again.")
		} else if wait {
			fmt.Fprintln(os.Stderr, "Submitted", id)
		}
	}
	if wait {
		return c.wait(id, timeout)
	}
	return c.show(j)
}
func (c *client) wait(id string, timeout time.Duration) error {
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	var last string
	for ctx.Err() == nil {
		var j jobs.Job
		if _, err := c.request(ctx, "GET", "/jobs/"+id, nil, &j); err != nil {
			if ctx.Err() != nil {
				break
			}
			return err
		}
		switch j.State {
		case jobs.Succeeded:
			return c.show(j)
		case jobs.Failed, jobs.Canceled:
			if err := c.show(j); err != nil {
				return err
			}
			return fmt.Errorf("job %s %s. Run stz logs %s or stz retry %s", id, j.State, id, id)
		}
		if j.State == jobs.Queued && !c.json {
			var p api.Pool
			if _, err := c.request(ctx, "GET", "/pool", nil, &p); err == nil {
				if reason := blocking(p); reason != "" && reason != last {
					fmt.Fprintln(os.Stderr, "Waiting:", reason)
					last = reason
				}
			}
		}
		select {
		case <-ctx.Done():
		case <-time.After(300 * time.Millisecond):
		}
	}
	return errors.New("wait timed out. Job was not canceled. Inspect with stz job " + id)
}

func (c *client) waitZero(timeout time.Duration) error {
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	last := "waiting for first inventory"
	for ctx.Err() == nil {
		var p api.Pool
		if _, err := c.request(ctx, "GET", "/pool", nil, &p); err != nil {
			if ctx.Err() != nil {
				break
			}
			return err
		}
		if p.WarmPool > 0 {
			return errors.New("warm pool prevents scale to zero. Set startup.warmPool to 0")
		}
		if !p.ObservedAt.IsZero() && p.InventoryError == "" && p.Workers == 0 && p.Queued == 0 && p.Running == 0 && p.Target == 0 && p.Starting == 0 {
			if c.json {
				return emit(p)
			}
			fmt.Println("Scaled to zero")
			return nil
		}
		if p.ZeroBlockedReason != "" {
			last = p.ZeroBlockedReason
		}
		select {
		case <-time.After(150 * time.Millisecond):
		case <-ctx.Done():
		}
	}
	return fmt.Errorf("timed out waiting for zero workers (%s). Check stz status", last)
}
