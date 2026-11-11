package s3store

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"hash"
	"io"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"golang.org/x/time/rate"
)

var (
	ErrAlreadyExists   = errors.New("s3 object already exists")
	ErrConditionFailed = errors.New("s3 conditional write failed")
	ErrNotFound        = errors.New("s3 object not found")
	ErrUploadNotFound  = errors.New("s3 multipart upload not found")
)

// Config contains the S3 destination and optional S3-compatible endpoint.
// When AccessKeyID and SecretAccessKey are empty, the AWS SDK's default
// credential chain is used.
type Config struct {
	Bucket               string
	Region               string
	Endpoint             string
	AccessKeyID          string
	SecretAccessKey      string
	SessionToken         string
	ForcePathStyle       bool
	KMSKeyID             string
	UploadBytesPerSecond int64
	// ObjectLockEnabled controls whether immutable archive writes request and
	// verify S3 Object Lock retention. A nil value preserves the historical
	// Object Lock behavior for library callers; command-line deployments pass
	// the explicit LOGVAULT_S3_OBJECT_LOCK_ENABLED setting.
	ObjectLockEnabled *bool
}

// ObjectRef identifies an immutable object version. ETag is informational;
// callers must use ChecksumSHA256 for content integrity.
type ObjectRef struct {
	Bucket          string
	Key             string
	VersionID       string
	ETag            string
	ContentLength   int64
	ChecksumSHA256  string // base64-encoded SHA-256, as returned by S3
	RetentionMode   string
	RetainUntil     time.Time
	SourceSHA256Hex string
}

type api interface {
	PutObject(context.Context, *s3.PutObjectInput, ...func(*s3.Options)) (*s3.PutObjectOutput, error)
	HeadObject(context.Context, *s3.HeadObjectInput, ...func(*s3.Options)) (*s3.HeadObjectOutput, error)
	GetObject(context.Context, *s3.GetObjectInput, ...func(*s3.Options)) (*s3.GetObjectOutput, error)
	CreateMultipartUpload(context.Context, *s3.CreateMultipartUploadInput, ...func(*s3.Options)) (*s3.CreateMultipartUploadOutput, error)
	UploadPart(context.Context, *s3.UploadPartInput, ...func(*s3.Options)) (*s3.UploadPartOutput, error)
	ListParts(context.Context, *s3.ListPartsInput, ...func(*s3.Options)) (*s3.ListPartsOutput, error)
	CompleteMultipartUpload(context.Context, *s3.CompleteMultipartUploadInput, ...func(*s3.Options)) (*s3.CompleteMultipartUploadOutput, error)
	AbortMultipartUpload(context.Context, *s3.AbortMultipartUploadInput, ...func(*s3.Options)) (*s3.AbortMultipartUploadOutput, error)
}

// Store uploads and reads version-addressed immutable S3 objects.
type Store struct {
	client            api
	bucket            string
	region            string
	kmsKey            string
	limiter           *rate.Limiter
	objectLockEnabled bool
}

func New(ctx context.Context, cfg Config) (*Store, error) {
	if strings.TrimSpace(cfg.Bucket) == "" {
		return nil, errors.New("s3 bucket is required")
	}
	if strings.TrimSpace(cfg.Region) == "" {
		return nil, errors.New("s3 region is required")
	}
	if (cfg.AccessKeyID == "") != (cfg.SecretAccessKey == "") {
		return nil, errors.New("s3 access key ID and secret access key must be set together")
	}
	if cfg.UploadBytesPerSecond < 0 {
		return nil, errors.New("s3 upload bytes per second must not be negative")
	}

	loadOptions := []func(*config.LoadOptions) error{config.WithRegion(cfg.Region)}
	if cfg.AccessKeyID != "" {
		loadOptions = append(loadOptions, config.WithCredentialsProvider(credentials.NewStaticCredentialsProvider(
			cfg.AccessKeyID,
			cfg.SecretAccessKey,
			cfg.SessionToken,
		)))
	}
	if cfg.Endpoint != "" {
		loadOptions = append(loadOptions, config.WithBaseEndpoint(cfg.Endpoint))
	}
	awsCfg, err := config.LoadDefaultConfig(ctx, loadOptions...)
	if err != nil {
		return nil, fmt.Errorf("load AWS configuration: %w", err)
	}
	client := s3.NewFromConfig(awsCfg, func(options *s3.Options) {
		options.UsePathStyle = cfg.ForcePathStyle
		// S3 composite multipart checksums cannot be validated as a plain
		// whole-object checksum by the SDK. LogVault verifies each uploaded
		// part and the complete source SHA-256 itself; suppress only the SDK's
		// repetitive "Skipped validation of multipart checksum" log message.
		options.DisableLogOutputChecksumValidationSkipped = true
	})
	return newWithAPI(client, cfg), nil
}

func newWithAPI(client api, cfg Config) *Store {
	objectLockEnabled := true
	if cfg.ObjectLockEnabled != nil {
		objectLockEnabled = *cfg.ObjectLockEnabled
	}
	s := &Store{client: client, bucket: cfg.Bucket, region: cfg.Region, kmsKey: cfg.KMSKeyID, objectLockEnabled: objectLockEnabled}
	if cfg.UploadBytesPerSecond > 0 {
		burst := 64 * 1024
		s.limiter = rate.NewLimiter(rate.Limit(cfg.UploadBytesPerSecond), burst)
	}
	return s
}

// ObjectLockEnabled reports whether this store requests and verifies S3
// Object Lock retention for immutable archive objects.
func (s *Store) ObjectLockEnabled() bool {
	return s.objectLockEnabled
}

func lockMode(enabled bool) string {
	if enabled {
		return string(types.ObjectLockModeCompliance)
	}
	return ""
}

// PutImmutable creates a new object version only when the key has no current
// object. sha256Hex must be the lowercase or uppercase hex SHA-256 of body.
// S3's multipart ETag is not a content hash and is never used for verification.
func (s *Store) PutImmutable(ctx context.Context, key string, body io.Reader, size int64, sha256Hex string, retainUntil time.Time) (ObjectRef, error) {
	if err := validateKey(key); err != nil {
		return ObjectRef{}, err
	}
	if body == nil {
		return ObjectRef{}, errors.New("s3 object body is required")
	}
	if size < 0 {
		return ObjectRef{}, errors.New("s3 object size must not be negative")
	}
	digest, err := hex.DecodeString(sha256Hex)
	if err != nil || len(digest) != sha256.Size {
		return ObjectRef{}, errors.New("sha256 must be a 64-character hex digest")
	}
	if !retainUntil.After(time.Now()) {
		return ObjectRef{}, errors.New("object retention deadline must be in the future")
	}
	retainUntil = retainUntil.UTC().Truncate(time.Second)
	if !retainUntil.After(time.Now()) {
		return ObjectRef{}, errors.New("object retention deadline must be at least one second in the future")
	}
	tracker, uploadBody, contentHash := s.prepareUpload(ctx, body, size, true)

	input := &s3.PutObjectInput{
		Bucket:            aws.String(s.bucket),
		Key:               aws.String(key),
		Body:              uploadBody,
		ContentLength:     aws.Int64(size),
		ChecksumAlgorithm: types.ChecksumAlgorithmSha256,
		ChecksumSHA256:    aws.String(base64.StdEncoding.EncodeToString(digest)),
		IfNoneMatch:       aws.String("*"),
		Metadata:          map[string]string{"logvault-sha256": strings.ToLower(sha256Hex)},
	}
	if s.objectLockEnabled {
		input.ObjectLockMode = types.ObjectLockModeCompliance
		input.ObjectLockRetainUntilDate = aws.Time(retainUntil)
	}
	if s.kmsKey != "" {
		input.ServerSideEncryption = types.ServerSideEncryptionAwsKms
		input.SSEKMSKeyId = aws.String(s.kmsKey)
	}
	output, err := s.client.PutObject(ctx, input)
	if err != nil {
		if isPreconditionFailed(err) {
			return ObjectRef{}, fmt.Errorf("%w: %s", ErrAlreadyExists, key)
		}
		return ObjectRef{}, fmt.Errorf("put immutable s3 object %q: %w", key, err)
	}
	if err := verifyUploadedContent(tracker, contentHash, size, digest); err != nil {
		return ObjectRef{}, fmt.Errorf("verify immutable s3 upload %q: %w", key, err)
	}
	if got := aws.ToString(output.ChecksumSHA256); got != "" && got != base64.StdEncoding.EncodeToString(digest) {
		return ObjectRef{}, fmt.Errorf("verify immutable s3 upload %q: server SHA-256 checksum mismatch", key)
	}
	return ObjectRef{
		Bucket:          s.bucket,
		Key:             key,
		VersionID:       aws.ToString(output.VersionId),
		ETag:            aws.ToString(output.ETag),
		ContentLength:   size,
		ChecksumSHA256:  aws.ToString(output.ChecksumSHA256),
		RetentionMode:   lockMode(s.objectLockEnabled),
		RetainUntil:     retainUntil,
		SourceSHA256Hex: strings.ToLower(sha256Hex),
	}, nil
}

// PutIfAbsent writes a state object only if the key has no current object.
// It intentionally does not set Object Lock retention, so it can be used with
// a mutable state bucket. Use a separate Store with no KMSKeyID when state
// objects should not inherit the archive bucket's KMS configuration.
func (s *Store) PutIfAbsent(ctx context.Context, key string, body io.Reader, size int64) (ObjectRef, error) {
	return s.putConditional(ctx, key, body, size, "*", "", ErrAlreadyExists)
}

// PutIfMatch replaces a state object only if its current ETag matches etag.
// The ETag is used only as an optimistic concurrency token, never as a
// content-integrity checksum.
func (s *Store) PutIfMatch(ctx context.Context, key string, body io.Reader, size int64, etag string) (ObjectRef, error) {
	if strings.TrimSpace(etag) == "" {
		return ObjectRef{}, errors.New("etag is required for conditional state update")
	}
	return s.putConditional(ctx, key, body, size, "", etag, ErrConditionFailed)
}

func (s *Store) putConditional(ctx context.Context, key string, body io.Reader, size int64, ifNoneMatch, ifMatch string, conditionErr error) (ObjectRef, error) {
	if err := validateKey(key); err != nil {
		return ObjectRef{}, err
	}
	if body == nil {
		return ObjectRef{}, errors.New("s3 object body is required")
	}
	if size < 0 {
		return ObjectRef{}, errors.New("s3 object size must not be negative")
	}
	tracker, uploadBody, _ := s.prepareUpload(ctx, body, size, false)
	input := &s3.PutObjectInput{
		Bucket:        aws.String(s.bucket),
		Key:           aws.String(key),
		Body:          uploadBody,
		ContentLength: aws.Int64(size),
	}
	if ifNoneMatch != "" {
		input.IfNoneMatch = aws.String(ifNoneMatch)
	}
	if ifMatch != "" {
		input.IfMatch = aws.String(ifMatch)
	}
	if s.kmsKey != "" {
		input.ServerSideEncryption = types.ServerSideEncryptionAwsKms
		input.SSEKMSKeyId = aws.String(s.kmsKey)
	}
	output, err := s.client.PutObject(ctx, input)
	if err != nil {
		if isPreconditionFailed(err) {
			return ObjectRef{}, fmt.Errorf("%w: %s", conditionErr, key)
		}
		return ObjectRef{}, fmt.Errorf("conditionally put s3 object %q: %w", key, err)
	}
	if tracker.read != size {
		return ObjectRef{}, fmt.Errorf("conditionally put s3 object %q: uploaded %d of %d bytes", key, tracker.read, size)
	}
	return ObjectRef{
		Bucket:        s.bucket,
		Key:           key,
		VersionID:     aws.ToString(output.VersionId),
		ETag:          aws.ToString(output.ETag),
		ContentLength: size,
	}, nil
}

func (s *Store) prepareUpload(ctx context.Context, body io.Reader, size int64, hashContent bool) (*boundedReader, io.Reader, hash.Hash) {
	tracker := &boundedReader{r: body, remaining: size}
	if seekable, ok := body.(io.ReadSeeker); ok {
		tracker.seekable = seekable
		tracker.seekStart, _ = seekable.Seek(0, io.SeekCurrent)
	}
	var stream io.Reader = tracker
	var contentHash hash.Hash
	if hashContent {
		contentHash = sha256.New()
		stream = &hashingReader{r: tracker, hash: contentHash}
	}
	if s.limiter != nil {
		stream = &rateLimitedReader{ctx: ctx, r: stream, limiter: s.limiter}
	}
	return tracker, stream, contentHash
}

func verifyUploadedContent(tracker *boundedReader, contentHash hash.Hash, size int64, expected []byte) error {
	if tracker.read != size {
		return fmt.Errorf("uploaded %d of %d bytes", tracker.read, size)
	}
	if contentHash != nil && !equalBytes(contentHash.Sum(nil), expected) {
		return errors.New("uploaded bytes do not match expected SHA-256")
	}
	return nil
}

func equalBytes(a, b []byte) bool {
	if len(a) != len(b) {
		return false
	}
	var diff byte
	for i := range a {
		diff |= a[i] ^ b[i]
	}
	return diff == 0
}

type boundedReader struct {
	r         io.Reader
	seekable  io.ReadSeeker
	seekStart int64
	remaining int64
	read      int64
}

func (r *boundedReader) Read(p []byte) (int, error) {
	if r.remaining == 0 {
		return 0, io.EOF
	}
	if int64(len(p)) > r.remaining {
		p = p[:r.remaining]
	}
	n, err := r.r.Read(p)
	r.remaining -= int64(n)
	r.read += int64(n)
	if err == nil && n == 0 {
		return 0, io.ErrNoProgress
	}
	return n, err
}

func (r *boundedReader) Seek(offset int64, whence int) (int64, error) {
	if r.seekable == nil {
		return 0, errors.New("upload body is not seekable")
	}
	end := r.read + r.remaining
	target, err := seekTarget(offset, whence, r.read, end)
	if err != nil {
		return 0, err
	}
	if _, err := r.seekable.Seek(r.seekStart+target, io.SeekStart); err != nil {
		return 0, err
	}
	r.read = target
	r.remaining = end - target
	return target, nil
}

func seekTarget(offset int64, whence int, current, end int64) (int64, error) {
	target := offset
	switch whence {
	case io.SeekStart:
	case io.SeekCurrent:
		target += current
	case io.SeekEnd:
		target += end
	default:
		return 0, errors.New("invalid seek mode")
	}
	if target < 0 || target > end {
		return 0, errors.New("seek is outside bounded upload body")
	}
	return target, nil
}

type hashingReader struct {
	r    io.ReadSeeker
	hash hash.Hash
}

func (r *hashingReader) Read(p []byte) (int, error) {
	n, err := r.r.Read(p)
	if n > 0 {
		_, _ = r.hash.Write(p[:n])
	}
	return n, err
}

func (r *hashingReader) Seek(offset int64, whence int) (int64, error) {
	position, err := r.r.Seek(offset, whence)
	if err == nil {
		r.hash.Reset()
	}
	return position, err
}

// Head returns metadata for the requested version. An empty versionID selects
// the current object version, so committed archives should always pass one.
func (s *Store) Head(ctx context.Context, key, versionID string) (ObjectRef, error) {
	if err := validateKey(key); err != nil {
		return ObjectRef{}, err
	}
	input := &s3.HeadObjectInput{Bucket: aws.String(s.bucket), Key: aws.String(key), ChecksumMode: types.ChecksumModeEnabled}
	if versionID != "" {
		input.VersionId = aws.String(versionID)
	}
	output, err := s.client.HeadObject(ctx, input)
	if err != nil {
		if isNotFound(err) {
			return ObjectRef{}, fmt.Errorf("%w: %s", ErrNotFound, key)
		}
		return ObjectRef{}, fmt.Errorf("head s3 object %q: %w", key, err)
	}
	return objectRefFromHead(s.bucket, key, output), nil
}

// Get opens the exact version when versionID is non-empty. The caller must
// close the returned body.
func (s *Store) Get(ctx context.Context, key, versionID string) (io.ReadCloser, ObjectRef, error) {
	if err := validateKey(key); err != nil {
		return nil, ObjectRef{}, err
	}
	input := &s3.GetObjectInput{Bucket: aws.String(s.bucket), Key: aws.String(key), ChecksumMode: types.ChecksumModeEnabled}
	if versionID != "" {
		input.VersionId = aws.String(versionID)
	}
	output, err := s.client.GetObject(ctx, input)
	if err != nil {
		if isNotFound(err) {
			return nil, ObjectRef{}, fmt.Errorf("%w: %s", ErrNotFound, key)
		}
		return nil, ObjectRef{}, fmt.Errorf("get s3 object %q: %w", key, err)
	}
	return output.Body, objectRefFromGet(s.bucket, key, output), nil
}

// HeadVersion inspects an exact immutable object version and returns its
// checksum metadata and Object Lock retention attributes.
func (s *Store) HeadVersion(ctx context.Context, key, versionID string) (ObjectRef, error) {
	if err := validateKey(key); err != nil {
		return ObjectRef{}, err
	}
	if strings.TrimSpace(versionID) == "" {
		return ObjectRef{}, errors.New("s3 object version ID is required")
	}
	out, err := s.client.HeadObject(ctx, &s3.HeadObjectInput{
		Bucket: aws.String(s.bucket), Key: aws.String(key),
		VersionId: aws.String(versionID), ChecksumMode: types.ChecksumModeEnabled,
	})
	if err != nil {
		return ObjectRef{}, fmt.Errorf("head exact s3 object version %q: %w", key, err)
	}
	ref := objectRefFromHead(s.bucket, key, out)
	if ref.VersionID != versionID {
		return ObjectRef{}, errors.New("S3 returned a different object version than requested")
	}
	return ref, nil
}

func validateKey(key string) error {
	if key == "" || strings.TrimSpace(key) != key {
		return errors.New("s3 object key is required and must not have surrounding whitespace")
	}
	if strings.HasPrefix(key, "/") || strings.ContainsRune(key, '\x00') {
		return errors.New("s3 object key must be relative and must not contain NUL")
	}
	for _, segment := range strings.Split(key, "/") {
		if segment == "" || segment == "." || segment == ".." {
			return errors.New("s3 object key must not contain empty, '.' or '..' path segments")
		}
	}
	return nil
}

func objectRefFromHead(bucket, key string, out *s3.HeadObjectOutput) ObjectRef {
	ref := ObjectRef{
		Bucket:          bucket,
		Key:             key,
		VersionID:       aws.ToString(out.VersionId),
		ETag:            aws.ToString(out.ETag),
		ContentLength:   aws.ToInt64(out.ContentLength),
		ChecksumSHA256:  aws.ToString(out.ChecksumSHA256),
		RetentionMode:   string(out.ObjectLockMode),
		SourceSHA256Hex: out.Metadata["logvault-sha256"],
	}
	if out.ObjectLockRetainUntilDate != nil {
		ref.RetainUntil = out.ObjectLockRetainUntilDate.UTC()
	}
	return ref
}

func objectRefFromGet(bucket, key string, out *s3.GetObjectOutput) ObjectRef {
	ref := ObjectRef{
		Bucket:          bucket,
		Key:             key,
		VersionID:       aws.ToString(out.VersionId),
		ETag:            aws.ToString(out.ETag),
		ContentLength:   aws.ToInt64(out.ContentLength),
		ChecksumSHA256:  aws.ToString(out.ChecksumSHA256),
		RetentionMode:   string(out.ObjectLockMode),
		SourceSHA256Hex: out.Metadata["logvault-sha256"],
	}
	if out.ObjectLockRetainUntilDate != nil {
		ref.RetainUntil = out.ObjectLockRetainUntilDate.UTC()
	}
	return ref
}

func isPreconditionFailed(err error) bool {
	var apiErr interface{ ErrorCode() string }
	if errors.As(err, &apiErr) {
		return apiErr.ErrorCode() == "PreconditionFailed" || apiErr.ErrorCode() == "ConditionalRequestConflict"
	}
	return false
}

func isNotFound(err error) bool {
	var apiErr interface{ ErrorCode() string }
	if errors.As(err, &apiErr) {
		code := apiErr.ErrorCode()
		return code == "NoSuchKey" || code == "NoSuchVersion" || code == "NotFound"
	}
	return false
}
