package s3store

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"sort"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
)

const (
	// DefaultMultipartPartSize is the size used when callers omit PartSize.
	DefaultMultipartPartSize int64 = 8 << 20
	minMultipartPartSize     int64 = 5 << 20
	maxMultipartParts              = 10_000
	maxMultipartObjectSize   int64 = 5 << 40
	maxMultipartPartSize     int64 = 5 << 30
)

// MultipartOptions defines an immutable archive upload. When the Store has
// Object Lock enabled, the upload also requests retention protection.
// PartSize defaults to DefaultMultipartPartSize.
type MultipartOptions struct {
	Key         string
	Size        int64
	PartSize    int64
	SHA256Hex   string
	RetainUntil time.Time
}

// MultipartPart is safe to serialize as part of the caller's durable state.
type MultipartPart struct {
	Number         int32  `json:"number"`
	ETag           string `json:"etag"`
	ChecksumSHA256 string `json:"checksum_sha256"`
	Size           int64  `json:"size"`
}

// MultipartCheckpoint contains all information needed to resume an upload in
// another process. Parts is advisory; ListParts reconciles it with S3 before
// completion, including the crash-after-upload-before-checkpoint case.
type MultipartCheckpoint struct {
	Bucket      string          `json:"bucket"`
	Key         string          `json:"key"`
	UploadID    string          `json:"upload_id"`
	Size        int64           `json:"size"`
	PartSize    int64           `json:"part_size"`
	SHA256Hex   string          `json:"sha256_hex"`
	RetainUntil time.Time       `json:"retain_until"`
	Parts       []MultipartPart `json:"parts,omitempty"`
}

// BeginMultipart initiates a new multipart archive upload. S3 multipart SHA256
// is composite, so the full source SHA-256 is also stored as object metadata.
func (s *Store) BeginMultipart(ctx context.Context, opts MultipartOptions) (MultipartCheckpoint, error) {
	if err := validateKey(opts.Key); err != nil {
		return MultipartCheckpoint{}, err
	}
	if opts.Size <= 0 || opts.Size > maxMultipartObjectSize {
		return MultipartCheckpoint{}, fmt.Errorf("multipart object size must be between 1 and %d bytes", maxMultipartObjectSize)
	}
	if opts.PartSize == 0 {
		opts.PartSize = DefaultMultipartPartSize
	}
	if opts.PartSize < minMultipartPartSize || opts.PartSize > maxMultipartPartSize {
		return MultipartCheckpoint{}, fmt.Errorf("multipart part size must be between %d and %d bytes", minMultipartPartSize, maxMultipartPartSize)
	}
	parts := 1 + (opts.Size-1)/opts.PartSize
	if parts > maxMultipartParts {
		return MultipartCheckpoint{}, fmt.Errorf("multipart object requires %d parts, maximum is %d", parts, maxMultipartParts)
	}
	digest, err := hex.DecodeString(opts.SHA256Hex)
	if err != nil || len(digest) != 32 {
		return MultipartCheckpoint{}, errors.New("sha256 must be a 64-character hex digest")
	}
	if !opts.RetainUntil.After(time.Now()) {
		return MultipartCheckpoint{}, errors.New("object retention deadline must be in the future")
	}
	retainUntil := opts.RetainUntil.UTC().Truncate(time.Second)
	input := &s3.CreateMultipartUploadInput{
		Bucket:            aws.String(s.bucket),
		Key:               aws.String(opts.Key),
		ChecksumAlgorithm: types.ChecksumAlgorithmSha256,
		ChecksumType:      types.ChecksumTypeComposite,
		Metadata:          map[string]string{"logvault-sha256": strings.ToLower(opts.SHA256Hex)},
	}
	if s.objectLockEnabled {
		input.ObjectLockMode = types.ObjectLockModeCompliance
		input.ObjectLockRetainUntilDate = aws.Time(retainUntil)
	}
	if s.kmsKey != "" {
		input.ServerSideEncryption = types.ServerSideEncryptionAwsKms
		input.SSEKMSKeyId = aws.String(s.kmsKey)
	}
	output, err := s.client.CreateMultipartUpload(ctx, input)
	if err != nil {
		return MultipartCheckpoint{}, fmt.Errorf("begin multipart s3 object %q: %w", opts.Key, err)
	}
	if aws.ToString(output.UploadId) == "" {
		return MultipartCheckpoint{}, errors.New("S3 returned an empty multipart upload ID")
	}
	return MultipartCheckpoint{
		Bucket: s.bucket, Key: opts.Key, UploadID: aws.ToString(output.UploadId),
		Size: opts.Size, PartSize: opts.PartSize, SHA256Hex: strings.ToLower(opts.SHA256Hex),
		RetainUntil: retainUntil,
	}, nil
}

// ListParts returns the S3-authoritative part list, replacing checkpoint.Parts.
func (s *Store) ListParts(ctx context.Context, checkpoint MultipartCheckpoint) (MultipartCheckpoint, error) {
	if err := s.validateCheckpoint(checkpoint); err != nil {
		return MultipartCheckpoint{}, err
	}
	var parts []MultipartPart
	var marker *string
	for {
		out, err := s.client.ListParts(ctx, &s3.ListPartsInput{
			Bucket: aws.String(checkpoint.Bucket), Key: aws.String(checkpoint.Key),
			UploadId: aws.String(checkpoint.UploadID), PartNumberMarker: marker,
		})
		if err != nil {
			if isUploadNotFound(err) {
				return MultipartCheckpoint{}, fmt.Errorf("%w: %s", ErrUploadNotFound, checkpoint.UploadID)
			}
			return MultipartCheckpoint{}, fmt.Errorf("list parts for %q: %w", checkpoint.Key, err)
		}
		for _, part := range out.Parts {
			p := MultipartPart{Number: aws.ToInt32(part.PartNumber), ETag: aws.ToString(part.ETag), ChecksumSHA256: aws.ToString(part.ChecksumSHA256), Size: aws.ToInt64(part.Size)}
			if err := validatePart(checkpoint, p); err != nil {
				return MultipartCheckpoint{}, fmt.Errorf("invalid part returned by S3: %w", err)
			}
			parts = append(parts, p)
		}
		if !aws.ToBool(out.IsTruncated) {
			break
		}
		if aws.ToString(out.NextPartNumberMarker) == "" {
			return MultipartCheckpoint{}, errors.New("S3 truncated ListParts response without a next marker")
		}
		marker = out.NextPartNumberMarker
	}
	sort.Slice(parts, func(i, j int) bool { return parts[i].Number < parts[j].Number })
	checkpoint.Parts = parts
	return checkpoint, nil
}

// UploadPart streams one exact byte range. The caller should checkpoint the
// returned part after success; ListParts can recover a successful part if the
// process exits before that checkpoint is persisted.
func (s *Store) UploadPart(ctx context.Context, checkpoint MultipartCheckpoint, number int32, body io.Reader, size int64) (MultipartPart, error) {
	if err := s.validateCheckpoint(checkpoint); err != nil {
		return MultipartPart{}, err
	}
	if body == nil {
		return MultipartPart{}, errors.New("multipart part body is required")
	}
	wantSize, err := expectedPartSize(checkpoint, number)
	if err != nil {
		return MultipartPart{}, err
	}
	if size != wantSize {
		return MultipartPart{}, fmt.Errorf("part %d size is %d, want %d", number, size, wantSize)
	}
	seekable, ok := body.(io.ReadSeeker)
	if !ok {
		return MultipartPart{}, errors.New("multipart part body must be seekable (for example, an io.SectionReader) to verify SHA-256 without buffering")
	}
	start, err := seekable.Seek(0, io.SeekCurrent)
	if err != nil {
		return MultipartPart{}, fmt.Errorf("locate multipart part reader: %w", err)
	}
	partHash := sha256.New()
	n, hashErr := io.CopyN(partHash, seekable, size)
	_, restoreErr := seekable.Seek(start, io.SeekStart)
	if restoreErr != nil {
		return MultipartPart{}, fmt.Errorf("rewind multipart part reader: %w", restoreErr)
	}
	if hashErr != nil || n != size {
		if hashErr != nil {
			return MultipartPart{}, fmt.Errorf("read exact multipart part for checksum: read %d of %d bytes: %w", n, size, hashErr)
		}
		return MultipartPart{}, fmt.Errorf("read exact multipart part for checksum: read %d of %d bytes", n, size)
	}
	localChecksum := base64.StdEncoding.EncodeToString(partHash.Sum(nil))
	exact := &exactReader{r: body, seekable: seekable, start: start, size: size, remaining: size}
	var stream io.Reader = exact
	if s.limiter != nil {
		stream = &rateLimitedReader{ctx: ctx, r: stream, limiter: s.limiter}
	}
	out, err := s.client.UploadPart(ctx, &s3.UploadPartInput{
		Bucket: aws.String(checkpoint.Bucket), Key: aws.String(checkpoint.Key), UploadId: aws.String(checkpoint.UploadID),
		PartNumber: aws.Int32(number), Body: stream, ContentLength: aws.Int64(size), ChecksumAlgorithm: types.ChecksumAlgorithmSha256,
		ChecksumSHA256: aws.String(localChecksum),
	})
	if err != nil {
		if isUploadNotFound(err) {
			return MultipartPart{}, fmt.Errorf("%w: %s", ErrUploadNotFound, checkpoint.UploadID)
		}
		return MultipartPart{}, fmt.Errorf("upload part %d for %q: %w", number, checkpoint.Key, err)
	}
	if exact.remaining != 0 {
		return MultipartPart{}, fmt.Errorf("part %d body ended before declared size", number)
	}
	if out == nil || aws.ToString(out.ETag) == "" || aws.ToString(out.ChecksumSHA256) == "" {
		return MultipartPart{}, errors.New("S3 upload part response omitted ETag or SHA-256 checksum")
	}
	if localChecksum != aws.ToString(out.ChecksumSHA256) {
		return MultipartPart{}, fmt.Errorf("part %d SHA-256 checksum from S3 does not match uploaded bytes", number)
	}
	return MultipartPart{Number: number, ETag: aws.ToString(out.ETag), ChecksumSHA256: aws.ToString(out.ChecksumSHA256), Size: size}, nil
}

// CompleteMultipart reconciles with S3, requires every expected part, and
// atomically creates the immutable key with If-None-Match. It then verifies the
// exact returned version's size and full source digest metadata. Object Lock
// retention is also verified when enabled on the Store.
func (s *Store) CompleteMultipart(ctx context.Context, checkpoint MultipartCheckpoint) (ObjectRef, error) {
	canonical, err := s.ListParts(ctx, checkpoint)
	if err != nil {
		return ObjectRef{}, err
	}
	wantCount := int(1 + (checkpoint.Size-1)/checkpoint.PartSize)
	if len(canonical.Parts) != wantCount {
		return ObjectRef{}, fmt.Errorf("multipart upload has %d of %d required parts", len(canonical.Parts), wantCount)
	}
	if len(checkpoint.Parts) != wantCount {
		return ObjectRef{}, fmt.Errorf("multipart upload has %d verified parts, want %d", len(checkpoint.Parts), wantCount)
	}
	verified := make(map[int32]MultipartPart, wantCount)
	for _, part := range checkpoint.Parts {
		if _, exists := verified[part.Number]; exists {
			return ObjectRef{}, fmt.Errorf("duplicate verified multipart part %d", part.Number)
		}
		verified[part.Number] = part
	}
	completed := make([]types.CompletedPart, 0, wantCount)
	for i, part := range canonical.Parts {
		if int(part.Number) != i+1 {
			return ObjectRef{}, fmt.Errorf("multipart upload is missing part %d", i+1)
		}
		expected, ok := verified[part.Number]
		if !ok || expected.Size != part.Size || expected.ChecksumSHA256 != part.ChecksumSHA256 || expected.ETag != part.ETag {
			return ObjectRef{}, fmt.Errorf("multipart part %d changed after verification", part.Number)
		}
		completed = append(completed, types.CompletedPart{
			PartNumber: aws.Int32(part.Number), ETag: aws.String(part.ETag), ChecksumSHA256: aws.String(part.ChecksumSHA256),
		})
	}
	out, err := s.client.CompleteMultipartUpload(ctx, &s3.CompleteMultipartUploadInput{
		Bucket: aws.String(checkpoint.Bucket), Key: aws.String(checkpoint.Key), UploadId: aws.String(checkpoint.UploadID),
		MultipartUpload: &types.CompletedMultipartUpload{Parts: completed}, IfNoneMatch: aws.String("*"),
		ChecksumType: types.ChecksumTypeComposite, MpuObjectSize: aws.Int64(checkpoint.Size),
	})
	if err != nil {
		if isPreconditionFailed(err) {
			return ObjectRef{}, fmt.Errorf("%w: %s", ErrAlreadyExists, checkpoint.Key)
		}
		if isUploadNotFound(err) {
			return ObjectRef{}, fmt.Errorf("%w: %s", ErrUploadNotFound, checkpoint.UploadID)
		}
		return ObjectRef{}, fmt.Errorf("complete multipart s3 object %q: %w", checkpoint.Key, err)
	}
	versionID := aws.ToString(out.VersionId)
	if versionID == "" && s.objectLockEnabled {
		return ObjectRef{}, errors.New("S3 completed multipart upload without a version ID while Object Lock is enabled")
	}
	headInput := &s3.HeadObjectInput{
		Bucket: aws.String(checkpoint.Bucket), Key: aws.String(checkpoint.Key), ChecksumMode: types.ChecksumModeEnabled,
	}
	if versionID != "" {
		headInput.VersionId = aws.String(versionID)
	}
	head, err := s.client.HeadObject(ctx, headInput)
	if err != nil {
		return ObjectRef{}, fmt.Errorf("verify completed multipart object %q: %w", checkpoint.Key, err)
	}
	if versionID != "" && aws.ToString(head.VersionId) != versionID {
		return ObjectRef{}, fmt.Errorf("completed multipart object version mismatch: version=%q want=%q", aws.ToString(head.VersionId), versionID)
	}
	ref := objectRefFromHead(checkpoint.Bucket, checkpoint.Key, head)
	if (versionID != "" && ref.VersionID != versionID) || ref.ContentLength != checkpoint.Size {
		return ObjectRef{}, fmt.Errorf("completed multipart object version/size mismatch: version=%q size=%d", ref.VersionID, ref.ContentLength)
	}
	if !strings.EqualFold(ref.SourceSHA256Hex, checkpoint.SHA256Hex) {
		return ObjectRef{}, errors.New("completed multipart object source SHA-256 metadata mismatch")
	}
	if s.objectLockEnabled && (ref.RetentionMode != string(types.ObjectLockModeCompliance) || ref.RetainUntil.Before(checkpoint.RetainUntil)) {
		return ObjectRef{}, errors.New("completed multipart object does not have the requested COMPLIANCE retention")
	}
	ref.ChecksumSHA256 = aws.ToString(out.ChecksumSHA256)
	if ref.ChecksumSHA256 == "" {
		ref.ChecksumSHA256 = aws.ToString(head.ChecksumSHA256)
	}
	if ref.ChecksumSHA256 == "" {
		return ObjectRef{}, errors.New("completed multipart object omitted its S3 SHA-256 checksum")
	}
	if headChecksum := aws.ToString(head.ChecksumSHA256); headChecksum != "" && ref.ChecksumSHA256 != headChecksum {
		return ObjectRef{}, errors.New("completed multipart object checksum changed between completion and HEAD")
	}
	return ref, nil
}

// AbortMultipart aborts an unfinished upload to release its stored parts.
func (s *Store) AbortMultipart(ctx context.Context, checkpoint MultipartCheckpoint) error {
	if err := s.validateCheckpoint(checkpoint); err != nil {
		return err
	}
	_, err := s.client.AbortMultipartUpload(ctx, &s3.AbortMultipartUploadInput{
		Bucket: aws.String(checkpoint.Bucket), Key: aws.String(checkpoint.Key), UploadId: aws.String(checkpoint.UploadID),
	})
	if err != nil && !isUploadNotFound(err) {
		return fmt.Errorf("abort multipart upload %q: %w", checkpoint.UploadID, err)
	}
	return nil
}

func (s *Store) validateCheckpoint(cp MultipartCheckpoint) error {
	if cp.Bucket != s.bucket || cp.Bucket == "" {
		return errors.New("multipart checkpoint bucket does not match store")
	}
	if err := validateKey(cp.Key); err != nil {
		return err
	}
	if strings.TrimSpace(cp.UploadID) == "" {
		return errors.New("multipart upload ID is required")
	}
	if cp.Size <= 0 || cp.Size > maxMultipartObjectSize || cp.PartSize < minMultipartPartSize || cp.PartSize > maxMultipartPartSize || 1+(cp.Size-1)/cp.PartSize > maxMultipartParts {
		return errors.New("invalid multipart checkpoint size or part size")
	}
	if len(cp.SHA256Hex) != 64 {
		return errors.New("multipart checkpoint SHA-256 must be a 64-character hex digest")
	}
	if _, err := hex.DecodeString(cp.SHA256Hex); err != nil {
		return errors.New("multipart checkpoint SHA-256 is not valid hex")
	}
	if !cp.RetainUntil.After(time.Now()) {
		return errors.New("multipart checkpoint retention deadline must be in the future")
	}
	return nil
}

func expectedPartSize(cp MultipartCheckpoint, number int32) (int64, error) {
	if number < 1 || int64(number) > (cp.Size+cp.PartSize-1)/cp.PartSize {
		return 0, errors.New("multipart part number is outside the expected range")
	}
	start := int64(number-1) * cp.PartSize
	remaining := cp.Size - start
	if remaining < cp.PartSize {
		return remaining, nil
	}
	return cp.PartSize, nil
}

func validatePart(cp MultipartCheckpoint, part MultipartPart) error {
	want, err := expectedPartSize(cp, part.Number)
	if err != nil {
		return err
	}
	if part.Size != want || part.ETag == "" || part.ChecksumSHA256 == "" {
		return fmt.Errorf("part %d has invalid size, ETag or SHA-256 checksum", part.Number)
	}
	return nil
}

func isUploadNotFound(err error) bool {
	var apiErr interface{ ErrorCode() string }
	return errors.As(err, &apiErr) && apiErr.ErrorCode() == "NoSuchUpload"
}

type exactReader struct {
	r         io.Reader
	seekable  io.ReadSeeker
	start     int64
	size      int64
	read      int64
	remaining int64
}

func (r *exactReader) Read(p []byte) (int, error) {
	if r.remaining == 0 {
		return 0, io.EOF
	}
	if int64(len(p)) > r.remaining {
		p = p[:r.remaining]
	}
	n, err := r.r.Read(p)
	r.remaining -= int64(n)
	r.read += int64(n)
	if r.remaining == 0 && err == io.EOF {
		return n, nil
	}
	if err == nil && n == 0 {
		return 0, io.ErrNoProgress
	}
	if err == io.EOF && r.remaining != 0 {
		return n, io.ErrUnexpectedEOF
	}
	return n, err
}

func (r *exactReader) Seek(offset int64, whence int) (int64, error) {
	target, err := seekTarget(offset, whence, r.read, r.size)
	if err != nil {
		return 0, err
	}
	if _, err := r.seekable.Seek(r.start+target, io.SeekStart); err != nil {
		return 0, err
	}
	r.read = target
	r.remaining = r.size - target
	return target, nil
}

type rateLimitedReader struct {
	ctx     context.Context
	r       io.Reader
	limiter interface {
		WaitN(context.Context, int) error
	}
}

func (r *rateLimitedReader) Read(p []byte) (int, error) {
	if len(p) > 64*1024 {
		p = p[:64*1024]
	}
	n, err := r.r.Read(p)
	if n > 0 {
		if waitErr := r.limiter.WaitN(r.ctx, n); waitErr != nil {
			return 0, waitErr
		}
	}
	return n, err
}

func (r *rateLimitedReader) Seek(offset int64, whence int) (int64, error) {
	seekable, ok := r.r.(io.ReadSeeker)
	if !ok {
		return 0, errors.New("rate-limited upload body is not seekable")
	}
	return seekable.Seek(offset, whence)
}
