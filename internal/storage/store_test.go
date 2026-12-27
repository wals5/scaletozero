package storage

import (
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestStoreSelection(t *testing.T) {
	t.Setenv("STZ_S3_ENDPOINT", "invalid")
	if _, err := Open(""); err == nil {
		t.Fatal("missing local root should require valid S3 settings")
	}
	store, err := Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	store.Close()
}

func TestInvalidS3Config(t *testing.T) {
	for _, endpoint := range []string{"", "ftp://example.com", "http://:80", "http://user:pass@localhost", "https://example.com/path", "http://localhost?param"} {
		if _, err := OpenS3(S3Config{Endpoint: endpoint, Bucket: "test-bucket", AccessKey: "test", SecretKey: "test"}); err == nil {
			t.Errorf("invalid endpoint accepted: %q", endpoint)
		}
	}
	if _, err := OpenS3(S3Config{Endpoint: "https://example.com", Bucket: "../bad", AccessKey: "test", SecretKey: "test"}); err == nil {
		t.Fatal("invalid bucket accepted")
	}
	if _, err := OpenS3(S3Config{Endpoint: "https://example.com", Bucket: "test-bucket"}); err == nil {
		t.Fatal("missing credentials accepted")
	}
}

func TestLocalCreateFailureRemovesPartialOutput(t *testing.T) {
	dir := t.TempDir()
	store, err := OpenLocal(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	const output = "results/job/attempt/data"
	if err := store.CreateOutput(t.Context(), output, strings.NewReader("short"), 10); !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatalf("truncated data returned %v", err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err := store.CreateOutput(ctx, output, strings.NewReader("x"), 1); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled create returned %v", err)
	}
	if _, err := os.Stat(filepath.Join(dir, output)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("unexpected partial output: %v", err)
	}
}
