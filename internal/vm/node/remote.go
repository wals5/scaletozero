package node

import (
	"bufio"
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"strings"
	"sync"
	"time"
)

const upgrade = "stz-stream"

// ErrInvalidSpec distinguishes an explicit launch rejection (for example,
// a node that cannot decode a template request) from a temporary outage.
var ErrInvalidSpec = errors.New("VM node rejected the launch specification")

type stream struct {
	net.Conn
	r *bufio.Reader
}

func (c *stream) Read(p []byte) (int, error) { return c.r.Read(p) }

// A completed migration sender must also signal EOF to the receiving QEMU.
func (c *stream) CloseWrite() error {
	if half, ok := c.Conn.(interface{ CloseWrite() error }); ok {
		return half.CloseWrite()
	}
	return c.Conn.Close()
}

func credentials(caFile, certFile, keyFile string) (*tls.Config, error) {
	ca, err := os.ReadFile(caFile)
	if err != nil {
		return nil, err
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(ca) {
		return nil, errors.New("invalid CA bundle")
	}
	pair, err := tls.LoadX509KeyPair(certFile, keyFile)
	if err != nil {
		return nil, err
	}
	return &tls.Config{MinVersion: tls.VersionTLS13, Certificates: []tls.Certificate{pair}, RootCAs: roots}, nil
}

type remote struct {
	base, addr string
	tls        *tls.Config
}

// NewRemote authenticates the node against caFile and the URL's hostname.
// Each stream gets its own TLS connection. No proxy or redirect is followed.
func NewRemote(endpoint, caFile, certFile, keyFile string) (Host, error) {
	u, err := url.Parse(endpoint)
	if err != nil || u.Scheme != "https" || u.Hostname() == "" || u.User != nil || (u.Path != "" && u.Path != "/") || u.RawQuery != "" || u.Fragment != "" || u.ForceQuery {
		return nil, errors.New("node endpoint must be an HTTPS origin")
	}
	cfg, err := credentials(caFile, certFile, keyFile)
	if err != nil {
		return nil, err
	}
	cfg.ServerName = u.Hostname()
	port := u.Port()
	if port == "" {
		port = "443"
	}
	return &remote{base: "https://" + u.Host, addr: net.JoinHostPort(u.Hostname(), port), tls: cfg}, nil
}

type dialRequest struct{ Handle, Channel string }

func (r *remote) open(ctx context.Context, path string, payload any) (net.Conn, http.Header, error) {
	b, err := json.Marshal(payload)
	if err != nil || len(b) > maxSpec {
		return nil, nil, errors.New("invalid node request")
	}
	ctx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	req, err := http.NewRequest("POST", r.base+path, bytes.NewReader(b))
	if err != nil {
		return nil, nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Connection", "Upgrade")
	req.Header.Set("Upgrade", upgrade)
	conn, err := (&tls.Dialer{Config: r.tls}).DialContext(ctx, "tcp", r.addr)
	if err != nil {
		return nil, nil, err
	}
	keep := false
	stop := context.AfterFunc(ctx, func() { conn.Close() })
	defer func() {
		stop()
		if !keep {
			conn.Close()
		}
	}()
	deadline, _ := ctx.Deadline()
	_ = conn.SetDeadline(deadline)
	if err := req.Write(conn); err != nil {
		return nil, nil, err
	}
	reader := bufio.NewReader(conn)
	resp, err := http.ReadResponse(reader, req)
	if err != nil {
		return nil, nil, err
	}
	if path == "/launch" {
		switch resp.StatusCode {
		case http.StatusBadRequest:
			return nil, nil, ErrInvalidSpec
		case http.StatusInsufficientStorage:
			return nil, nil, ErrCapacity
		}
	}
	if resp.StatusCode != 101 || resp.Header.Get("Upgrade") != upgrade {
		return nil, nil, fmt.Errorf("node %s: %s", path, resp.Status)
	}
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	if err := conn.SetDeadline(time.Time{}); err != nil {
		return nil, nil, err
	}
	keep = true
	return &stream{conn, reader}, resp.Header, nil
}

type session struct {
	host                  *remote
	handle, send, receive string
	lease                 net.Conn
	once                  sync.Once
	err                   error
}

func (r *remote) Launch(ctx context.Context, s Spec) (Machine, error) {
	conn, h, err := r.open(ctx, "/launch", s)
	if err != nil {
		return nil, err
	}
	m := &session{host: r, lease: conn, handle: h.Get("Stz-Handle"), send: h.Get("Stz-Send"), receive: h.Get("Stz-Receive")}
	if m.handle == "" || !strings.HasPrefix(m.send, "unix:/") || !strings.HasPrefix(m.receive, "unix:/") {
		conn.Close()
		return nil, errors.New("invalid machine handle")
	}
	return m, nil
}

func (m *session) URI(channel string) string {
	switch channel {
	case Send:
		return m.send
	case Receive:
		return m.receive
	default:
		return ""
	}
}

func (m *session) Dial(ctx context.Context, channel string) (net.Conn, error) {
	conn, _, err := m.host.open(ctx, "/dial", dialRequest{m.handle, channel})
	return conn, err
}

func (m *session) Close() error {
	m.once.Do(func() {
		defer m.lease.Close()
		_ = m.lease.SetDeadline(time.Now().Add(5 * time.Second))
		if _, err := m.lease.Write([]byte{1}); err != nil {
			m.err = err
			return
		}
		var ack [1]byte
		if _, err := m.lease.Read(ack[:]); err != nil {
			m.err = err
		} else if ack[0] != 1 {
			m.err = errors.New("node did not confirm shutdown")
		}
	})
	return m.err
}

// Check contacts the configured daemon without acquiring a VM lease. Keep
// this out of normal startup so a failed primary cannot block a fallback.
func (r *remote) Check(ctx context.Context) error {
	return r.get(ctx, "/healthz", nil)
}

func (r *remote) Capacity(ctx context.Context) (Capacity, error) {
	var report Capacity
	if err := r.get(ctx, "/capacity", &report); err != nil {
		return Capacity{}, err
	}
	if !report.Valid() {
		return Capacity{}, errors.New("invalid VM node capacity report")
	}
	return report, nil
}

func (r *remote) get(ctx context.Context, path string, out any) error {
	req, err := http.NewRequestWithContext(ctx, "GET", r.base+path, nil)
	if err != nil {
		return err
	}
	client := http.Client{Transport: &http.Transport{TLSClientConfig: r.tls, DisableKeepAlives: true}, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	res, err := client.Do(req)
	if err != nil {
		return err
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		if path == "/capacity" {
			return fmt.Errorf("node capacity returned %s, check vm-node version and capacity flags", res.Status)
		}
		return fmt.Errorf("node health returned %s", res.Status)
	}
	if out != nil {
		return json.NewDecoder(io.LimitReader(res.Body, 4096)).Decode(out)
	}
	return nil
}
