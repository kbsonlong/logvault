package archive

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"
	"time"

	"logvault/internal/s3store"
)

type S3Objects struct {
	Store *s3store.Store
}

func (s S3Objects) ObjectLockEnabled() bool {
	return s.Store != nil && s.Store.ObjectLockEnabled()
}

func (s S3Objects) PutImmutable(ctx context.Context, key string, body io.Reader, size int64, sha256Hex string, retainUntil time.Time) (ObjectRef, error) {
	ref, err := s.Store.PutImmutable(ctx, key, body, size, sha256Hex, retainUntil)
	if errors.Is(err, s3store.ErrAlreadyExists) {
		return ObjectRef{}, fmt.Errorf("%w: %s", ErrObjectAlreadyExists, key)
	}
	if err != nil {
		return ObjectRef{}, err
	}
	return archiveObjectRef(ref, sha256Hex, retainUntil), nil
}

func (s S3Objects) Get(ctx context.Context, key, versionID string) (io.ReadCloser, ObjectRef, error) {
	body, ref, err := s.Store.Get(ctx, key, versionID)
	if err != nil {
		return nil, ObjectRef{}, err
	}
	return body, archiveObjectRef(ref, "", ref.RetainUntil), nil
}

func (s S3Objects) VerifyCompletedMultipartObject(ctx context.Context, object ObjectRef, size int64, sha256Hex string, retainUntil time.Time) error {
	if object.VersionID == "" && s.Store.ObjectLockEnabled() {
		return errors.New("completed multipart object has no version ID")
	}
	var (
		actual s3store.ObjectRef
		err    error
	)
	if object.VersionID == "" {
		actual, err = s.Store.Head(ctx, object.Key, "")
	} else {
		actual, err = s.Store.HeadVersion(ctx, object.Key, object.VersionID)
	}
	if err != nil {
		return err
	}
	if (object.VersionID != "" && actual.VersionID != object.VersionID) || actual.ContentLength != size {
		return errors.New("completed multipart object version or size does not match checkpoint")
	}
	if !strings.EqualFold(actual.SourceSHA256Hex, sha256Hex) {
		return errors.New("completed multipart object SHA-256 metadata does not match checkpoint")
	}
	if s.Store.ObjectLockEnabled() && (actual.RetentionMode != "COMPLIANCE" || actual.RetainUntil.Before(retainUntil)) {
		return errors.New("completed multipart object is missing the requested COMPLIANCE retention")
	}
	return nil
}

func (s S3Objects) BeginMultipart(ctx context.Context, checkpoint MultipartCheckpoint) (MultipartCheckpoint, error) {
	created, err := s.Store.BeginMultipart(ctx, s3store.MultipartOptions{
		Key: checkpoint.Key, Size: checkpoint.Size, PartSize: checkpoint.PartSize,
		SHA256Hex: checkpoint.SHA256, RetainUntil: checkpoint.RetainUntil,
	})
	if err != nil {
		return MultipartCheckpoint{}, err
	}
	return archiveMultipartCheckpoint(created), nil
}

func (s S3Objects) ListMultipartParts(ctx context.Context, checkpoint MultipartCheckpoint) (MultipartCheckpoint, error) {
	parts, err := s.Store.ListParts(ctx, s3MultipartCheckpoint(checkpoint))
	if errors.Is(err, s3store.ErrUploadNotFound) {
		return MultipartCheckpoint{}, fmt.Errorf("%w: %s", ErrMultipartUploadNotFound, checkpoint.UploadID)
	}
	if err != nil {
		return MultipartCheckpoint{}, err
	}
	return archiveMultipartCheckpoint(parts), nil
}

func (s S3Objects) UploadMultipartPart(ctx context.Context, checkpoint MultipartCheckpoint, number int32, body io.Reader, size int64) (MultipartPart, error) {
	part, err := s.Store.UploadPart(ctx, s3MultipartCheckpoint(checkpoint), number, body, size)
	if errors.Is(err, s3store.ErrUploadNotFound) {
		return MultipartPart{}, fmt.Errorf("%w: %s", ErrMultipartUploadNotFound, checkpoint.UploadID)
	}
	if err != nil {
		return MultipartPart{}, err
	}
	return archiveMultipartPart(part), nil
}

func (s S3Objects) CompleteMultipart(ctx context.Context, checkpoint MultipartCheckpoint) (ObjectRef, error) {
	ref, err := s.Store.CompleteMultipart(ctx, s3MultipartCheckpoint(checkpoint))
	if errors.Is(err, s3store.ErrAlreadyExists) {
		return ObjectRef{}, fmt.Errorf("%w: %s", ErrObjectAlreadyExists, checkpoint.Key)
	}
	if errors.Is(err, s3store.ErrUploadNotFound) {
		return ObjectRef{}, fmt.Errorf("%w: %s", ErrMultipartUploadNotFound, checkpoint.UploadID)
	}
	if err != nil {
		return ObjectRef{}, err
	}
	return archiveObjectRef(ref, checkpoint.SHA256, checkpoint.RetainUntil), nil
}

func (s S3Objects) AbortMultipart(ctx context.Context, checkpoint MultipartCheckpoint) error {
	err := s.Store.AbortMultipart(ctx, s3MultipartCheckpoint(checkpoint))
	if errors.Is(err, s3store.ErrUploadNotFound) {
		return nil
	}
	return err
}

func s3MultipartCheckpoint(checkpoint MultipartCheckpoint) s3store.MultipartCheckpoint {
	parts := make([]s3store.MultipartPart, 0, len(checkpoint.Parts))
	for _, part := range checkpoint.Parts {
		parts = append(parts, s3store.MultipartPart{
			Number: part.Number, ETag: part.ETag,
			ChecksumSHA256: part.ChecksumSHA256, Size: part.Size,
		})
	}
	return s3store.MultipartCheckpoint{
		Bucket: checkpoint.Bucket, Key: checkpoint.Key, UploadID: checkpoint.UploadID,
		Size: checkpoint.Size, PartSize: checkpoint.PartSize, SHA256Hex: checkpoint.SHA256,
		RetainUntil: checkpoint.RetainUntil, Parts: parts,
	}
}

func archiveMultipartCheckpoint(checkpoint s3store.MultipartCheckpoint) MultipartCheckpoint {
	parts := make([]MultipartPart, 0, len(checkpoint.Parts))
	for _, part := range checkpoint.Parts {
		parts = append(parts, archiveMultipartPart(part))
	}
	return MultipartCheckpoint{
		Bucket: checkpoint.Bucket, Key: checkpoint.Key, UploadID: checkpoint.UploadID,
		Size: checkpoint.Size, PartSize: checkpoint.PartSize, SHA256: checkpoint.SHA256Hex,
		RetainUntil: checkpoint.RetainUntil, Parts: parts,
	}
}

func archiveMultipartPart(part s3store.MultipartPart) MultipartPart {
	return MultipartPart{Number: part.Number, ETag: part.ETag, ChecksumSHA256: part.ChecksumSHA256, Size: part.Size}
}

func archiveObjectRef(ref s3store.ObjectRef, digest string, retainUntil time.Time) ObjectRef {
	return ObjectRef{
		Bucket: ref.Bucket, Key: ref.Key, VersionID: ref.VersionID,
		ETag: ref.ETag, Size: ref.ContentLength, SHA256: digest, ChecksumSHA256: ref.ChecksumSHA256,
		RetainUntil: retainUntil,
	}
}

// S3StateStore keeps mutable partition state under the partition-state/ prefix.
// State objects must not receive per-object Object Lock retention, even when the
// containing bucket has Object Lock enabled for archive objects.
type S3StateStore struct {
	Store *s3store.Store
}

// maxStateRecordBytes leaves room to read and compact state records written by
// older versions that persisted one ObjectRef per uploaded file. New writes
// omit that redundant list, so normal records remain small; the larger bounded
// read limit provides a one-time migration path for existing partitions.
const maxStateRecordBytes = 16 << 20

func (s S3StateStore) Load(ctx context.Context, partitionID string) (State, string, error) {
	key := stateKey(partitionID)
	body, ref, err := s.Store.Get(ctx, key, "")
	if errors.Is(err, s3store.ErrNotFound) {
		return State{}, "", ErrNotFound
	}
	if err != nil {
		return State{}, "", err
	}
	defer body.Close()
	data, err := io.ReadAll(io.LimitReader(body, maxStateRecordBytes+1))
	if err != nil {
		return State{}, "", fmt.Errorf("read state record: %w", err)
	}
	if len(data) > maxStateRecordBytes {
		return State{}, "", fmt.Errorf("state record exceeds %d MiB", maxStateRecordBytes>>20)
	}
	var state State
	if err := json.Unmarshal(data, &state); err != nil {
		return State{}, "", fmt.Errorf("decode state record: %w", err)
	}
	if state.PartitionID != partitionID {
		return State{}, "", errors.New("state record partition ID does not match requested partition")
	}
	if ref.ETag == "" {
		return State{}, "", errors.New("state object has no ETag for conditional update")
	}
	return state, ref.ETag, nil
}

func (s S3StateStore) Create(ctx context.Context, state State) (string, error) {
	data, err := json.Marshal(state)
	if err != nil {
		return "", err
	}
	ref, err := s.Store.PutIfAbsent(ctx, stateKey(state.PartitionID), bytes.NewReader(data), int64(len(data)))
	if errors.Is(err, s3store.ErrAlreadyExists) {
		return "", ErrConflict
	}
	if err != nil {
		return "", err
	}
	return ref.ETag, nil
}

func (s S3StateStore) CompareAndSwap(ctx context.Context, state State, etag string) (string, error) {
	if etag == "" {
		return "", errors.New("state ETag is required for compare-and-swap")
	}
	data, err := json.Marshal(state)
	if err != nil {
		return "", err
	}
	ref, err := s.Store.PutIfMatch(ctx, stateKey(state.PartitionID), bytes.NewReader(data), int64(len(data)), etag)
	if errors.Is(err, s3store.ErrConditionFailed) {
		return "", ErrConflict
	}
	if err != nil {
		return "", err
	}
	return ref.ETag, nil
}

func stateKey(partitionID string) string {
	sum := sha256.Sum256([]byte(partitionID))
	return "partition-state/" + hex.EncodeToString(sum[:]) + ".json"
}
