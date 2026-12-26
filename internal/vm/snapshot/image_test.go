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

func TestPrivateImageReaders(t *testing.T) {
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
	if err := i.Restore(t.Context(), nil, nil); err == nil {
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
		src, dst := net.Pipe()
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
	if err := i.file.Truncate(0); err != nil {
		t.Fatal(err)
	}
	a, b := net.Pipe()
	defer a.Close()
	defer b.Close()
	if err := i.send(t.Context(), a); !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatal("truncation", err)
	}
}

func TestCancelBlockedRestore(t *testing.T) {
	i, err := New(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer i.Close()
	if _, err := i.file.Write([]byte("state")); err != nil {
		t.Fatal(err)
	}
	i.size = 5
	a, b := net.Pipe()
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
