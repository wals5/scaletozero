package storage

import (
	"context"
	"errors"
	"io"
	"io/fs"
	"net/http"
	"net/url"

	"github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/credentials"
	"github.com/minio/minio-go/v7/pkg/s3utils"
)

type S3Config struct {
	Endpoint, Bucket, Region           string
	AccessKey, SecretKey, SessionToken string
}

func OpenS3(cfg S3Config) (Store, error) {
	u, err := url.Parse(cfg.Endpoint)
	if err != nil || (u.Scheme != "https" && u.Scheme != "http") ||
		u.Hostname() == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" ||
		(u.Path != "" && u.Path != "/") {
		return nil, errors.New("STZ_S3_ENDPOINT must be an http(s)://host[:port] URL")
	}
	if s3utils.CheckValidBucketNameStrict(cfg.Bucket) != nil {
		return nil, errors.New("invalid STZ_S3_BUCKET")
	}
	if cfg.AccessKey == "" || cfg.SecretKey == "" {
		return nil, errors.New("AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY are required")
	}
	if cfg.Region == "" {
		cfg.Region = "us-east-1"
	}
	client, err := minio.NewCore(u.Host, &minio.Options{
		Creds:        credentials.NewStaticV4(cfg.AccessKey, cfg.SecretKey, cfg.SessionToken),
		Secure:       u.Scheme == "https",
		Region:       cfg.Region,
		BucketLookup: minio.BucketLookupPath,
		// MinIO counts the initial request. A streaming PUT cannot rewind.
		// Let the controller retry by opening the input and using a fresh key.
		MaxRetries: 1,
	})
	if err != nil {
		return nil, err
	}
	return &s3{client, cfg.Bucket}, nil
}

type s3 struct {
	client *minio.Core
	bucket string
}

func (s *s3) Close() error { return nil }

func (s *s3) OpenInput(ctx context.Context, key string) (io.ReadCloser, int64, error) {
	body, info, _, err := s.client.GetObject(ctx, s.bucket, key, minio.GetObjectOptions{})
	if minio.ToErrorResponse(err).Code == "NoSuchKey" {
		return nil, 0, fs.ErrNotExist
	}
	return body, info.Size, err
}

func (s *s3) CreateOutput(ctx context.Context, key string, src io.Reader, size int64) error {
	opts := minio.PutObjectOptions{DisableMultipart: true}
	opts.SetMatchETagExcept("*")
	_, err := s.client.Client.PutObject(ctx, s.bucket, key, src, size, opts)
	switch minio.ToErrorResponse(err).StatusCode {
	case http.StatusPreconditionFailed, http.StatusConflict:
		return fs.ErrExist
	}
	return err
}
