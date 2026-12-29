// pressureengine is a synchronous test engine for live VM resizing.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/netip"
	"net/url"
	"os"
	"runtime"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/wals5/scaletozero/internal/protocol"
)

func main() {
	addr, err := netip.ParseAddrPort(os.Getenv("STZ_ENGINE_ADDR"))
	if err != nil || !addr.Addr().IsLoopback() || addr.Port() == 0 {
		log.Fatal("expected a loopback STZ_ENGINE_ADDR")
	}
	mux, err := newHandler(os.Getenv("STZ_LOAD_URL"), 250*time.Millisecond)
	if err != nil {
		log.Fatal(err)
	}
	// Go 1.24 determines the default when the process starts. Leave room
	// for CPUs brought online later and for the control loop.
	runtime.GOMAXPROCS(max(8, runtime.NumCPU()+1))
	srv := http.Server{Addr: addr.String(), Handler: mux, ReadTimeout: 5 * time.Second, IdleTimeout: 30 * time.Second}
	log.Fatal(srv.ListenAndServe())
}

type engine struct {
	base     string
	client   *http.Client
	interval time.Duration
	active   atomic.Bool
}

func newHandler(base string, interval time.Duration) (http.Handler, error) {
	u, err := url.Parse(base)
	if err != nil || u.Scheme != "http" || u.Hostname() == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" || (u.Path != "" && u.Path != "/") {
		return nil, errors.New("STZ_LOAD_URL must be an HTTP origin")
	}
	e := &engine{base: "http://" + u.Host, interval: interval, client: &http.Client{
		Timeout:       5 * time.Second,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /ready", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	mux.HandleFunc("POST /work", e.work)
	mux.HandleFunc("GET /ticks", e.stream)
	mux.HandleFunc("GET /query", e.stream)
	return mux, nil
}

// Record one execution before writing any output. The client supplies the
// identity across snapshot restores. Repeated load polls are not starts.
func (e *engine) stream(w http.ResponseWriter, r *http.Request) {
	id := r.URL.Query().Get("attempt")
	if id == "" {
		http.Error(w, "missing attempt", http.StatusBadRequest)
		return
	}
	req, err := http.NewRequestWithContext(r.Context(), http.MethodPost, e.base+"/start?attempt="+url.QueryEscape(id), nil)
	if err != nil {
		http.Error(w, "invalid start request", http.StatusBadRequest)
		return
	}
	resp, err := e.client.Do(req)
	if err != nil {
		http.Error(w, "start failed", http.StatusBadGateway)
		return
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusNoContent {
		http.Error(w, "start rejected", http.StatusBadGateway)
		return
	}
	if r.URL.Path == "/ticks" {
		e.ticks(w, r, id)
		return
	}
	io.WriteString(w, id+"\n")
	if http.NewResponseController(w).Flush() == nil && e.run(r.Context(), id) == nil {
		io.WriteString(w, id+"\n")
	}
}

// Flush numbered application messages independently of the load control
// loop. The final count also catches a lost tail or an early EOF.
func (e *engine) ticks(w http.ResponseWriter, r *http.Request, id string) {
	w.Header().Set("X-Stream-ID", id)
	ctx, cancel := context.WithCancel(r.Context())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- e.run(ctx, id) }()
	tick := time.NewTicker(10 * time.Millisecond)
	defer tick.Stop()
	writer := http.NewResponseController(w)
	for seq := 0; ; seq++ {
		select {
		case <-tick.C:
			if _, err := fmt.Fprintln(w, seq); err != nil || writer.Flush() != nil {
				return
			}
		case err := <-done:
			if err == nil {
				fmt.Fprintln(w, "end", seq)
			}
			return
		}
	}
}

func (e *engine) work(w http.ResponseWriter, r *http.Request) {
	var t protocol.Task
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, protocol.MaxBody))
	dec.DisallowUnknownFields()
	if dec.Decode(&t) != nil || dec.Decode(new(any)) != io.EOF || !t.Valid() {
		http.Error(w, "invalid task", http.StatusBadRequest)
		return
	}
	if !e.active.CompareAndSwap(false, true) {
		http.Error(w, "engine busy", http.StatusConflict)
		return
	}
	defer e.active.Store(false)
	if err := e.run(r.Context(), t.Attempt); err != nil {
		log.Printf("load control: %v", err)
		http.Error(w, "load control failed", http.StatusBadGateway)
		return
	}
	body := t.Attempt + "\n"
	req, err := http.NewRequestWithContext(r.Context(), http.MethodPut, e.base+"/"+t.Output, strings.NewReader(body))
	if err != nil {
		http.Error(w, "bad output key", http.StatusBadRequest)
		return
	}
	req.Header.Set("If-None-Match", "*")
	req.Header.Set("Content-Type", "text/plain")
	resp, err := e.client.Do(req)
	if err != nil {
		http.Error(w, "output upload failed", http.StatusBadGateway)
		return
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		http.Error(w, "output rejected", http.StatusBadGateway)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(protocol.Result{Output: t.Output, Bytes: int64(len(body))})
}

func (e *engine) run(ctx context.Context, attempt string) (err error) {
	var current load
	defer func() { err = errors.Join(err, current.apply(target{})) }()
	ticker := time.NewTicker(e.interval)
	defer ticker.Stop()
	for {
		// Report what was applied, including the initial zero-load state.
		q := url.Values{"attempt": {attempt}, "cpu": {strconv.Itoa(current.workers)}, "memory_mib": {strconv.Itoa(len(current.blocks))}}
		next, err := e.poll(ctx, q)
		if err != nil {
			return err
		}
		if next != nil {
			if next.Done {
				return nil
			}
			if err := current.apply(*next); err != nil {
				return err
			}
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		}
	}
}

// A temporary network failure during migration must preserve the active
// attempt and its last applied target. The caller owns the work deadline.
func (e *engine) poll(ctx context.Context, q url.Values) (*target, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, e.base+"/load?"+q.Encode(), nil)
	if err != nil {
		return nil, err
	}
	resp, err := e.client.Do(req)
	if err != nil {
		return nil, ctx.Err()
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 500 || resp.StatusCode == 429 || resp.StatusCode == 408 {
		return nil, nil
	}
	if resp.StatusCode != 200 {
		return nil, errors.New("load request rejected")
	}
	var t target
	if err := json.NewDecoder(io.LimitReader(resp.Body, 4096)).Decode(&t); err != nil {
		return nil, err
	}
	return &t, nil
}
