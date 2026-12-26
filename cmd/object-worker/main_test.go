package main

import (
	"errors"
	"net"
	"os"
	"strings"
	"syscall"
	"testing"
)

func TestRejectInvalidListenAddress(t *testing.T) {
	for _, addr := range []string{"", "localhost:8000", "0.0.0.0:9000", "127.0.0.1:0", "[::]:8080"} {
		if err := run(addr, "", "copy", 0); err == nil || !strings.Contains(err.Error(), "STZ_ENGINE_ADDR") {
			t.Errorf("invalid engine address %q returned %v", addr, err)
		}
	}
}

func TestStoreSelection(t *testing.T) {
	t.Setenv("STZ_S3_ENDPOINT", "invalid")
	if _, err := openStore(""); err == nil {
		t.Fatal("missing local root should require valid S3 settings")
	}
	store, err := openStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	store.Close()
}

func TestRunStartupErrors(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	addr := ln.Addr().String()
	root := t.TempDir()
	if err := run(addr, root+"/missing", "copy", 0); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("nonexistent root: %v", err)
	}
	if err := run(addr, root, "invalid", 0); err == nil || !strings.Contains(err.Error(), "operation") {
		t.Fatalf("invalid operation: %v", err)
	}
	if err := run(addr, root, "copy", 0); !errors.Is(err, syscall.EADDRINUSE) {
		t.Fatalf("already occupied address: %v", err)
	}
}
