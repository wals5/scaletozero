package node

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"io"
	"log"
	"net"
	"net/http"
	"sync"
	"time"

	"github.com/wals5/scaletozero/internal/protocol"
)

// The controller certificate is privileged. In particular QMP provides
// administrative access to QEMU, so only trusted controllers belong on this CA.
type daemon struct {
	host     Host
	ctx      context.Context
	mu       sync.Mutex
	wg       sync.WaitGroup
	machines map[string]entry
}
type entry struct {
	machine Machine
	owner   *x509.Certificate
}

// Server accepts requests from controllers authenticated by the node's CA.
type Server struct {
	host Host
	tls  *tls.Config
}

func NewServer(host Host, caFile, certFile, keyFile string) (*Server, error) {
	cfg, err := credentials(caFile, certFile, keyFile)
	if err != nil {
		return nil, err
	}
	cfg.ClientAuth = tls.RequireAndVerifyClientCert
	cfg.ClientCAs = cfg.RootCAs
	return &Server{host: host, tls: cfg}, nil
}

func (s *Server) Serve(ctx context.Context, ln net.Listener) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	d := &daemon{host: s.host, ctx: ctx, machines: make(map[string]entry)}
	server := http.Server{Handler: d, ReadTimeout: 10 * time.Second, MaxHeaderBytes: 16 << 10, BaseContext: func(net.Listener) context.Context { return ctx }}
	done := make(chan error, 1)
	go func() { done <- server.Serve(tls.NewListener(ln, s.tls)) }()
	var err error
	select {
	case err = <-done:
	case <-ctx.Done():
		server.Close()
		err = <-done
	}
	// Hijacked connections are not tracked by http.Server.
	d.mu.Lock()
	cancel()
	d.mu.Unlock()
	d.wg.Wait()
	if errors.Is(err, http.ErrServerClosed) {
		return nil
	}
	return err
}

func (d *daemon) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method == "GET" && r.URL.Path == "/healthz" {
		w.WriteHeader(200)
		return
	}
	if r.Method == "GET" && r.URL.Path == "/capacity" {
		reporter, ok := d.host.(Reporter)
		if !ok {
			http.Error(w, "node has no capacity budget", http.StatusNotImplemented)
			return
		}
		report, err := reporter.Capacity(r.Context())
		if err != nil {
			http.Error(w, "cannot read node capacity", http.StatusServiceUnavailable)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(report)
		return
	}
	if r.Method != "POST" || r.Header.Get("Upgrade") != upgrade || r.TLS == nil || len(r.TLS.VerifiedChains) == 0 {
		http.Error(w, "invalid request", 400)
		return
	}
	d.mu.Lock()
	if d.ctx.Err() != nil {
		d.mu.Unlock()
		http.Error(w, "shutting down", 503)
		return
	}
	d.wg.Add(1)
	d.mu.Unlock()
	defer d.wg.Done()
	owner := r.TLS.PeerCertificates[0]
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxSpec))
	if err != nil || !json.Valid(body) {
		http.Error(w, "invalid request", 400)
		return
	}
	dec := json.NewDecoder(bytes.NewReader(body))
	dec.DisallowUnknownFields()
	switch r.URL.Path {
	case "/launch":
		var s Spec
		if dec.Decode(&s) != nil {
			http.Error(w, "invalid specification", 400)
			return
		}
		m, err := d.host.Launch(r.Context(), s)
		if errors.Is(err, ErrCapacity) {
			http.Error(w, err.Error(), http.StatusInsufficientStorage)
			return
		}
		if err != nil {
			log.Printf("launch failed: %v", err)
			http.Error(w, "cannot launch machine", 500)
			return
		}
		d.hold(w, m, owner)
	case "/dial":
		var req dialRequest
		if dec.Decode(&req) != nil {
			http.Error(w, "invalid channel", 400)
			return
		}
		d.mu.Lock()
		e, ok := d.machines[req.Handle]
		d.mu.Unlock()
		if !ok || !owner.Equal(e.owner) {
			http.NotFound(w, r)
			return
		}
		peer, err := e.machine.Dial(r.Context(), req.Channel)
		if err != nil {
			http.Error(w, "channel unavailable", 502)
			return
		}
		conn, err := switchProtocol(w)
		if err != nil {
			peer.Close()
			return
		}
		stop := context.AfterFunc(d.ctx, func() { conn.Close() })
		defer stop()
		relay(conn, peer)
	default:
		http.NotFound(w, r)
	}
}

func switchProtocol(w http.ResponseWriter) (net.Conn, error) {
	conn, rw, err := http.NewResponseController(w).Hijack()
	if err != nil {
		return nil, err
	}
	conn.SetDeadline(time.Now().Add(5 * time.Second))
	w.Header().Set("Connection", "Upgrade")
	w.Header().Set("Upgrade", upgrade)
	rw.WriteString("HTTP/1.1 101 Switching Protocols\r\n")
	w.Header().Write(rw)
	rw.WriteString("\r\n")
	if err := rw.Flush(); err != nil {
		conn.Close()
		return nil, err
	}
	conn.SetDeadline(time.Time{})
	return &stream{conn, rw.Reader}, nil
}

// The launch stream is a lease. EOF (including controller failure) also
// releases the machine. Explicit close is acknowledged only after reaping.
func (d *daemon) hold(w http.ResponseWriter, m Machine, owner *x509.Certificate) {
	handle := protocol.NewID()
	d.mu.Lock()
	d.machines[handle] = entry{m, owner}
	d.mu.Unlock()
	w.Header().Set("Stz-Handle", handle)
	w.Header().Set("Stz-Send", m.URI(Send))
	w.Header().Set("Stz-Receive", m.URI(Receive))
	conn, err := switchProtocol(w)
	var request [1]byte
	if err == nil {
		defer conn.Close()
		stop := context.AfterFunc(d.ctx, func() { conn.Close() })
		defer stop()
		_, err = io.ReadFull(conn, request[:])
	}
	d.mu.Lock()
	delete(d.machines, handle)
	d.mu.Unlock()
	if closeErr := m.Close(); closeErr == nil && err == nil && request[0] == 1 {
		conn.SetWriteDeadline(time.Now().Add(time.Second))
		_, _ = conn.Write([]byte{1})
	}
}
