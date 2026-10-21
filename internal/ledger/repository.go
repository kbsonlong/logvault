package ledger

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"

	"logvault/internal/s3store"
)

var ErrConflict = errors.New("ledger state changed concurrently")

// Repository persists one CAS-protected state document per partition.
type Repository interface {
	Load(context.Context, string) (partitionState, string, error)
	CompareAndSwap(context.Context, string, string, partitionState) error
	Reference(string) string
}

// S3Repository requires a separate mutable state bucket. The object ETag is
// only an optimistic concurrency token and is never treated as a data hash.
type S3Repository struct {
	store          *s3store.Store
	prefix, bucket string
}

func NewS3Repository(store *s3store.Store, bucket, prefix string) (*S3Repository, error) {
	if store == nil || bucket == "" {
		return nil, errors.New("s3 state store and bucket are required")
	}
	if prefix == "" {
		prefix = "ledger-state"
	}
	return &S3Repository{store: store, bucket: bucket, prefix: prefix}, nil
}

func (r *S3Repository) key(date string) string       { return r.prefix + "/" + date + ".json" }
func (r *S3Repository) Reference(date string) string { return "s3://" + r.bucket + "/" + r.key(date) }

func (r *S3Repository) Load(ctx context.Context, date string) (partitionState, string, error) {
	body, ref, err := r.store.Get(ctx, r.key(date), "")
	if errors.Is(err, s3store.ErrNotFound) {
		return newState(date), "", nil
	}
	if err != nil {
		return partitionState{}, "", err
	}
	defer body.Close()
	data, err := io.ReadAll(io.LimitReader(body, MaxStateBytes+1))
	if err != nil {
		return partitionState{}, "", fmt.Errorf("read ledger state: %w", err)
	}
	if len(data) > MaxStateBytes {
		return partitionState{}, "", errors.New("ledger state exceeds size limit")
	}
	var state partitionState
	if err := json.Unmarshal(data, &state); err != nil {
		return partitionState{}, "", fmt.Errorf("decode ledger state: %w", err)
	}
	if err := validateState(state, date); err != nil {
		return partitionState{}, "", fmt.Errorf("validate ledger state: %w", err)
	}
	if ref.ETag == "" {
		return partitionState{}, "", errors.New("s3 ledger state has no ETag for CAS")
	}
	return state, ref.ETag, nil
}

func (r *S3Repository) CompareAndSwap(ctx context.Context, date, etag string, state partitionState) error {
	if err := validateState(state, date); err != nil {
		return err
	}
	data, err := json.Marshal(state)
	if err != nil {
		return err
	}
	if len(data) > MaxStateBytes {
		return errors.New("ledger state exceeds size limit")
	}
	if etag == "" {
		_, err = r.store.PutIfAbsent(ctx, r.key(date), bytes.NewReader(data), int64(len(data)))
	} else {
		_, err = r.store.PutIfMatch(ctx, r.key(date), bytes.NewReader(data), int64(len(data)), etag)
	}
	if errors.Is(err, s3store.ErrAlreadyExists) || errors.Is(err, s3store.ErrConditionFailed) {
		return ErrConflict
	}
	return err
}
