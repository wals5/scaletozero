// Package storage reads immutable input objects and writes per-attempt results
// to a local directory or S3.
package storage

import (
	"context"
	"errors"
	"io"
	"os"
)

// Store reads immutable inputs and creates a new object for each attempt.
// The controller publishes the successful attempt only after CreateOutput returns.
type Store interface {
	io.Closer
	OpenInput(context.Context, string) (io.ReadCloser, int64, error)
	CreateOutput(context.Context, string, io.Reader, int64) error
}

// The store uses a single conditional PUT, including for staged command output.
const MaxObjectSize int64 = 5 << 30

var ErrTooLarge = errors.New("unsupported object size")

// Open uses a local directory when root is set. Otherwise it reads the S3
// configuration from the worker environment.
func Open(root string) (Store, error) {
	if root != "" {
		return OpenLocal(root)
	}
	return OpenS3(S3Config{
		Endpoint:     os.Getenv("STZ_S3_ENDPOINT"),
		Bucket:       os.Getenv("STZ_S3_BUCKET"),
		Region:       os.Getenv("STZ_S3_REGION"),
		AccessKey:    os.Getenv("AWS_ACCESS_KEY_ID"),
		SecretKey:    os.Getenv("AWS_SECRET_ACCESS_KEY"),
		SessionToken: os.Getenv("AWS_SESSION_TOKEN"),
	})
}
