// Package network keeps a VM's forwarding state outside both migration hosts.
// QEMU stream netdevs carry big-endian length-prefixed Ethernet frames.
package network

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"sync"
	"time"
)

// Switch owns the gateway and all attached links. One guest can transmit at
// a time. Frame boundaries are the unit of cutover in both directions.
type Switch struct {
	gateway         net.Conn
	frames          sync.RWMutex
	mu              sync.Mutex
	active, pending *Port
	done            chan struct{}
	err             error
	wg              sync.WaitGroup
}

type Port struct {
	s    *Switch
	conn net.Conn
}

func NewSwitch(gateway net.Conn) *Switch {
	s := &Switch{gateway: gateway, done: make(chan struct{})}
	s.start(nil, gateway)
	return s
}

func (s *Switch) Done() <-chan struct{} { return s.done }

// Prepare takes ownership even on failure. A shadow NIC cannot inject traffic.
func (s *Switch) Prepare(link net.Conn) (*Port, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.err != nil || s.pending != nil {
		link.Close()
		if s.err != nil {
			return nil, s.err
		}
		return nil, errors.New("migration already prepared")
	}
	p := &Port{s: s, conn: link}
	s.pending = p
	s.start(p, link)
	return p, nil
}

// Commit fences the previous NIC before releasing its transport. A delayed
// read or close from the old instance cannot affect the new attachment.
func (p *Port) Commit() error {
	s := p.s
	s.frames.Lock()
	defer s.frames.Unlock()
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.err != nil {
		return s.err
	}
	if p != s.pending {
		return errors.New("stale network attachment")
	}
	old := s.active
	s.active, s.pending = p, nil
	if old != nil {
		old.conn.Close()
	}
	return nil
}

func (p *Port) Abort() {
	s := p.s
	s.mu.Lock()
	defer s.mu.Unlock()
	if p == s.pending {
		s.pending = nil
		p.conn.Close()
	}
}

func (s *Switch) start(from *Port, src net.Conn) {
	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		buf := make([]byte, 4+65536)
		for {
			frame, err := readFrame(src, buf)
			if err == nil {
				err = s.forward(from, frame)
			}
			if err != nil {
				s.lost(from, err)
				return
			}
		}
	}()
}

func readFrame(r io.Reader, buf []byte) ([]byte, error) {
	if _, err := io.ReadFull(r, buf[:4]); err != nil {
		return nil, err
	}
	size := binary.BigEndian.Uint32(buf)
	if size < 14 || size > uint32(len(buf)-4) {
		return nil, fmt.Errorf("invalid Ethernet frame size %d", size)
	}
	packet := buf[:size+4]
	_, err := io.ReadFull(r, packet[4:])
	return packet, err
}

func (s *Switch) forward(from *Port, packet []byte) error {
	// Never hold mu across I/O. Close must interrupt a stuck receiver.
	s.frames.RLock()
	defer s.frames.RUnlock()
	s.mu.Lock()
	if s.err != nil {
		s.mu.Unlock()
		return s.err
	}
	var dst net.Conn
	if s.active != nil {
		switch from {
		case nil:
			dst = s.active.conn
		case s.active:
			dst = s.gateway
		}
	}
	s.mu.Unlock()
	if dst == nil {
		return nil
	}
	// Backpressure is bounded. A partial frame poisons this stream and
	// must never be spliced onto a replacement socket.
	if err := dst.SetWriteDeadline(time.Now().Add(5 * time.Second)); err != nil {
		return err
	}
	n, err := dst.Write(packet)
	if err == nil && n != len(packet) {
		return io.ErrShortWrite
	}
	return err
}

func (s *Switch) lost(p *Port, err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if p != nil && p != s.active {
		if p == s.pending {
			s.pending = nil
			p.conn.Close()
		}
		return
	}
	if s.err != nil {
		return
	}
	s.err = err
	close(s.done)
	s.gateway.Close()
	if s.active != nil {
		s.active.conn.Close()
	}
	if s.pending != nil {
		s.pending.conn.Close()
	}
	s.pending, s.active = nil, nil
}

func (s *Switch) Close() {
	s.lost(nil, net.ErrClosed)
	s.wg.Wait()
}
