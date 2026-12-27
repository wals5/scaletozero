package snapshot

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"os"
	"sync"
	"testing"
	"time"
)

// Exercise the local sendfile path and the tunnel's bounded reader with
// the same concurrent clones, truncated image and blocked receiver.
func TestPrivateImageReaders(t *testing.T) {
	t.Run("tunnel", func(t *testing.T) { checkReaders(t, net.Pipe) })
	t.Run("local", func(t *testing.T) {
		ln, err := net.Listen("unix", t.TempDir()+"/q")
		if err != nil {
			t.Fatal(err)
		}
		defer ln.Close()
		checkReaders(t, func() (net.Conn, net.Conn) {
			writer, err := net.Dial("unix", ln.Addr().String())
			if err != nil {
				t.Fatal(err)
			}
			if err := writer.(*net.UnixConn).SetWriteBuffer(4096); err != nil {
				t.Fatal(err)
			}
			reader, err := ln.Accept()
			if err != nil {
				t.Fatal(err)
			}
			return writer, reader
		})
	})
}

func checkReaders(t *testing.T, pair func() (net.Conn, net.Conn)) {
	dir := t.TempDir()
	i, err := New(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer i.Close()
	entries, err := os.ReadDir(dir)
	if err != nil || len(entries) != 0 {
		t.Fatal("left reusable state on disk", entries, err)
	}
	if timing, err := i.Restore(t.Context(), nil, nil); err == nil || timing != nil {
		t.Fatal("accepted incomplete snapshot")
	}
	data := bytes.Repeat([]byte("VM image\n"), 10000)
	n, err := i.file.Write(data)
	if err != nil {
		t.Fatal(err)
	}
	i.size = int64(n)
	if err := i.Capture(t.Context(), nil, nil); err == nil {
		t.Fatal("overwrote an existing template")
	}
	var wg sync.WaitGroup
	for range 6 {
		src, dst := pair()
		wg.Add(2)
		go func() {
			defer wg.Done()
			defer src.Close()
			if err := i.send(t.Context(), src); err != nil {
				t.Error(err)
			}
		}()
		go func() {
			defer wg.Done()
			defer dst.Close()
			got, err := io.ReadAll(dst)
			if err != nil || !bytes.Equal(got, data) {
				t.Errorf("mixed restore offsets: %d bytes: %v", len(got), err)
			}
		}()
	}
	wg.Wait()
	checkBlocked(t, i, pair)
	if err := i.file.Truncate(0); err != nil {
		t.Fatal(err)
	}
	a, b := pair()
	defer a.Close()
	defer b.Close()
	if err := i.send(t.Context(), a); !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatal("truncation", err)
	}
}

func checkBlocked(t *testing.T, i *Image, pair func() (net.Conn, net.Conn)) {
	a, b := pair()
	defer a.Close()
	defer b.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- i.send(ctx, a) }()
	select {
	case err := <-done:
		if err == nil || ctx.Err() == nil {
			t.Fatal("cancellation not propagated", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("blocked copy outlived its context")
	}
}
