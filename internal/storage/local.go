package storage

import (
	"context"
	"errors"
	"io"
	"io/fs"
	"os"
	"path"
	"strings"
)

// OpenLocal uses a shared directory as an object store for local testing.
func OpenLocal(dir string) (Store, error) {
	root, err := os.OpenRoot(dir)
	if err != nil {
		return nil, err
	}
	return &local{root}, nil
}

type local struct{ *os.Root }

func (l *local) OpenInput(_ context.Context, key string) (io.ReadCloser, int64, error) {
	info, err := l.Lstat("inputs")
	if err != nil {
		return nil, 0, err
	}
	if !info.IsDir() {
		return nil, 0, fs.ErrInvalid
	}
	// A separate root prevents a symlink under inputs from reading results.
	inputs, err := l.OpenRoot("inputs")
	if err != nil {
		return nil, 0, err
	}
	defer inputs.Close()
	name := strings.TrimPrefix(key, "inputs/")
	info, err = inputs.Stat(name)
	if err != nil {
		return nil, 0, err
	}
	if !info.Mode().IsRegular() {
		return nil, 0, fs.ErrInvalid
	}
	f, err := inputs.Open(name)
	return f, info.Size(), err
}

func (l *local) CreateOutput(ctx context.Context, key string, src io.Reader, size int64) error {
	dir := ""
	for part := range strings.SplitSeq(path.Dir(key), "/") {
		dir = path.Join(dir, part)
		if err := l.Mkdir(dir, 0700); err != nil {
			if !errors.Is(err, fs.ErrExist) {
				return err
			}
			// Reject existing symlinks, including links back into inputs.
			info, err := l.Lstat(dir)
			if err != nil {
				return err
			}
			if !info.IsDir() {
				return fs.ErrInvalid
			}
		}
	}
	dst, err := l.OpenFile(key, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		return err
	}
	n, err := io.Copy(dst, src)
	err = errors.Join(err, dst.Close(), ctx.Err())
	if err == nil && n != size {
		err = io.ErrUnexpectedEOF
	}
	if err != nil {
		_ = l.Remove(key)
	}
	return err
}
