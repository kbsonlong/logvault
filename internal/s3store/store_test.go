package s3store

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"io"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
)

type fakeAPI struct {
	putInput             *s3.PutObjectInput
	putOutput            *s3.PutObjectOutput
	putErr               error
	putUploadBody        io.Reader
	headInput            *s3.HeadObjectInput
	headOut              *s3.HeadObjectOutput
	getInput             *s3.GetObjectInput
	getOut               *s3.GetObjectOutput
	createMultipartInput *s3.CreateMultipartUploadInput
	createMultipartOut   *s3.CreateMultipartUploadOutput
	uploadPartInput      *s3.UploadPartInput
	uploadPartOut        *s3.UploadPartOutput
	uploadPartBody       io.Reader
	listPartsInput       *s3.ListPartsInput
	listPartsOut         *s3.ListPartsOutput
	completeInput        *s3.CompleteMultipartUploadInput
	completeOut          *s3.CompleteMultipartUploadOutput
	completeErr          error
	multipartHeadOut     *s3.HeadObjectOutput
}

func (f *fakeAPI) PutObject(_ context.Context, input *s3.PutObjectInput, _ ...func(*s3.Options)) (*s3.PutObjectOutput, error) {
	f.putInput = input
	f.putUploadBody = input.Body
	var body []byte
	if f.putErr == nil && input.Body != nil {
		var err error
		body, err = io.ReadAll(input.Body)
		if err != nil {
			return nil, err
		}
	}
	if f.putOutput == nil {
		sum := sha256.Sum256(body)
		f.putOutput = &s3.PutObjectOutput{VersionId: aws.String("v-1"), ETag: aws.String("etag"), ChecksumSHA256: aws.String(base64.StdEncoding.EncodeToString(sum[:]))}
	}
	return f.putOutput, f.putErr
}

func (f *fakeAPI) HeadObject(_ context.Context, input *s3.HeadObjectInput, _ ...func(*s3.Options)) (*s3.HeadObjectOutput, error) {
	f.headInput = input
	if input.VersionId != nil && f.multipartHeadOut != nil {
		return f.multipartHeadOut, nil
	}
	if f.headOut == nil {
		f.headOut = &s3.HeadObjectOutput{VersionId: aws.String("v-1"), ContentLength: aws.Int64(7), ETag: aws.String("etag"), ObjectLockMode: types.ObjectLockModeCompliance}
	}
	return f.headOut, nil
}

func (f *fakeAPI) GetObject(_ context.Context, input *s3.GetObjectInput, _ ...func(*s3.Options)) (*s3.GetObjectOutput, error) {
	f.getInput = input
	if f.getOut == nil {
		f.getOut = &s3.GetObjectOutput{Body: io.NopCloser(strings.NewReader("payload")), VersionId: aws.String("v-1"), ContentLength: aws.Int64(7)}
	}
	return f.getOut, nil
}

func (f *fakeAPI) CreateMultipartUpload(_ context.Context, input *s3.CreateMultipartUploadInput, _ ...func(*s3.Options)) (*s3.CreateMultipartUploadOutput, error) {
	f.createMultipartInput = input
	if f.createMultipartOut == nil {
		f.createMultipartOut = &s3.CreateMultipartUploadOutput{UploadId: aws.String("upload-1")}
	}
	return f.createMultipartOut, nil
}

func (f *fakeAPI) UploadPart(_ context.Context, input *s3.UploadPartInput, _ ...func(*s3.Options)) (*s3.UploadPartOutput, error) {
	f.uploadPartInput = input
	f.uploadPartBody = input.Body
	data, err := io.ReadAll(input.Body)
	if err != nil {
		return nil, err
	}
	if f.uploadPartOut == nil {
		sum := sha256.Sum256(data)
		f.uploadPartOut = &s3.UploadPartOutput{ETag: aws.String("etag-part"), ChecksumSHA256: aws.String(base64.StdEncoding.EncodeToString(sum[:]))}
	}
	return f.uploadPartOut, nil
}

func (f *fakeAPI) ListParts(_ context.Context, input *s3.ListPartsInput, _ ...func(*s3.Options)) (*s3.ListPartsOutput, error) {
	f.listPartsInput = input
	if f.listPartsOut == nil {
		f.listPartsOut = &s3.ListPartsOutput{}
	}
	return f.listPartsOut, nil
}

func (f *fakeAPI) CompleteMultipartUpload(_ context.Context, input *s3.CompleteMultipartUploadInput, _ ...func(*s3.Options)) (*s3.CompleteMultipartUploadOutput, error) {
	f.completeInput = input
	if f.completeOut == nil {
		f.completeOut = &s3.CompleteMultipartUploadOutput{VersionId: aws.String("v-mpu"), ChecksumSHA256: aws.String("composite-checksum")}
	}
	return f.completeOut, f.completeErr
}

func (f *fakeAPI) AbortMultipartUpload(context.Context, *s3.AbortMultipartUploadInput, ...func(*s3.Options)) (*s3.AbortMultipartUploadOutput, error) {
	return &s3.AbortMultipartUploadOutput{}, nil
}

func TestPutImmutableSetsLockChecksumAndIfNoneMatch(t *testing.T) {
	fake := &fakeAPI{}
	store := newWithAPI(fake, Config{Bucket: "archive", Region: "us-east-1", KMSKeyID: "key-arn"})
	deadline := time.Now().Add(400 * 24 * time.Hour).UTC().Truncate(time.Second)
	ref, err := store.PutImmutable(context.Background(), "partition=20261020/attempt=a/data/logs", strings.NewReader("payload"), 7,
		"239f59ed55e737c77147cf55ad0c1b030b6d7ee748a7426952f9b852d5a935e5", deadline)
	if err != nil {
		t.Fatal(err)
	}
	if got := aws.ToString(fake.putInput.IfNoneMatch); got != "*" {
		t.Fatalf("IfNoneMatch = %q, want *", got)
	}
	if fake.putInput.ObjectLockMode != types.ObjectLockModeCompliance {
		t.Fatalf("ObjectLockMode = %q", fake.putInput.ObjectLockMode)
	}
	if !fake.putInput.ObjectLockRetainUntilDate.Equal(deadline) {
		t.Fatalf("ObjectLockRetainUntilDate = %s, want %s", fake.putInput.ObjectLockRetainUntilDate, deadline)
	}
	if aws.ToString(fake.putInput.ChecksumSHA256) != "I59Z7VXnN8dxR89VrQwbAwttfudIp0JpUvm4UtWpNeU=" {
		t.Fatalf("unexpected checksum SHA-256: %q", aws.ToString(fake.putInput.ChecksumSHA256))
	}
	if fake.putInput.ServerSideEncryption != types.ServerSideEncryptionAwsKms || aws.ToString(fake.putInput.SSEKMSKeyId) != "key-arn" {
		t.Fatal("SSE-KMS key was not included")
	}
	if ref.ETag != "etag" || ref.VersionID != "v-1" || ref.ChecksumSHA256 != "I59Z7VXnN8dxR89VrQwbAwttfudIp0JpUvm4UtWpNeU=" {
		t.Fatalf("unexpected object ref: %+v", ref)
	}
	if fake.putInput.Metadata["logvault-sha256"] != "239f59ed55e737c77147cf55ad0c1b030b6d7ee748a7426952f9b852d5a935e5" {
		t.Fatal("immutable object did not persist its full source SHA-256 metadata")
	}
}

func TestPutImmutableCanDisableObjectLockWhileKeepingIntegrityChecks(t *testing.T) {
	fake := &fakeAPI{}
	disabled := false
	store := newWithAPI(fake, Config{Bucket: "archive", Region: "us-east-1", ObjectLockEnabled: &disabled})
	deadline := time.Now().Add(time.Hour).UTC().Truncate(time.Second)
	ref, err := store.PutImmutable(context.Background(), "archive/object", strings.NewReader("payload"), 7,
		"239f59ed55e737c77147cf55ad0c1b030b6d7ee748a7426952f9b852d5a935e5", deadline)
	if err != nil {
		t.Fatal(err)
	}
	if fake.putInput.ObjectLockMode != "" || fake.putInput.ObjectLockRetainUntilDate != nil {
		t.Fatal("disabled Object Lock was sent to S3")
	}
	if ref.VersionID == "" || ref.ChecksumSHA256 == "" || ref.SourceSHA256Hex == "" {
		t.Fatalf("integrity metadata was not retained: %+v", ref)
	}
}

func TestConditionalStateWrites(t *testing.T) {
	fake := &fakeAPI{}
	store := newWithAPI(fake, Config{Bucket: "state", Region: "us-east-1"})
	if _, err := store.PutIfAbsent(context.Background(), "partitions/p1/state.json", strings.NewReader("{}"), 2); err != nil {
		t.Fatal(err)
	}
	if got := aws.ToString(fake.putInput.IfNoneMatch); got != "*" {
		t.Fatalf("IfNoneMatch = %q, want *", got)
	}
	if fake.putInput.ObjectLockMode != "" || fake.putInput.ObjectLockRetainUntilDate != nil {
		t.Fatal("state put unexpectedly set Object Lock")
	}
	if _, err := store.PutIfMatch(context.Background(), "partitions/p1/state.json", strings.NewReader("{}"), 2, "etag-1"); err != nil {
		t.Fatal(err)
	}
	if got := aws.ToString(fake.putInput.IfMatch); got != "etag-1" {
		t.Fatalf("IfMatch = %q, want etag-1", got)
	}
	if aws.ToString(fake.putInput.IfNoneMatch) != "" {
		t.Fatal("IfNoneMatch must not be set on PutIfMatch")
	}
}

func TestPutImmutableRejectsInvalidInput(t *testing.T) {
	store := newWithAPI(&fakeAPI{}, Config{Bucket: "archive", Region: "us-east-1"})
	goodHash := "239f59ed55e737c77147cf55ad0c1b030b6d7ee748a7426952f9b852d5a935e5"
	for _, tc := range []struct {
		name        string
		key         string
		hash        string
		retainUntil time.Time
	}{
		{name: "absolute key", key: "/absolute", hash: goodHash, retainUntil: time.Now().Add(time.Hour)},
		{name: "traversal key", key: "partitions/../secret", hash: goodHash, retainUntil: time.Now().Add(time.Hour)},
		{name: "bad checksum", key: "partitions/p1/a", hash: "bad", retainUntil: time.Now().Add(time.Hour)},
		{name: "expired retention", key: "partitions/p1/a", hash: goodHash, retainUntil: time.Now().Add(-time.Hour)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := store.PutImmutable(context.Background(), tc.key, strings.NewReader("payload"), 7, tc.hash, tc.retainUntil)
			if err == nil {
				t.Fatal("expected validation error")
			}
		})
	}
}

func TestGetAndHeadUseRequestedVersion(t *testing.T) {
	fake := &fakeAPI{}
	store := newWithAPI(fake, Config{Bucket: "archive", Region: "us-east-1"})
	ref, err := store.Head(context.Background(), "partition=20261020/a", "v-2")
	if err != nil {
		t.Fatal(err)
	}
	if aws.ToString(fake.headInput.VersionId) != "v-2" || ref.VersionID != "v-1" {
		t.Fatalf("head did not use requested version: input=%q ref=%+v", aws.ToString(fake.headInput.VersionId), ref)
	}
	body, _, err := store.Get(context.Background(), "partition=20261020/a", "v-3")
	if err != nil {
		t.Fatal(err)
	}
	defer body.Close()
	if aws.ToString(fake.getInput.VersionId) != "v-3" {
		t.Fatalf("get VersionId = %q, want v-3", aws.ToString(fake.getInput.VersionId))
	}
}

func TestHeadVersionUsesExactVersionAndReturnsRetention(t *testing.T) {
	deadline := time.Now().UTC().Add(400 * 24 * time.Hour).Truncate(time.Second)
	fake := &fakeAPI{multipartHeadOut: &s3.HeadObjectOutput{
		VersionId: aws.String("v-exact"), ContentLength: aws.Int64(17),
		Metadata:       map[string]string{"logvault-sha256": strings.Repeat("a", 64)},
		ObjectLockMode: types.ObjectLockModeCompliance, ObjectLockRetainUntilDate: aws.Time(deadline),
	}}
	store := newWithAPI(fake, Config{Bucket: "archive", Region: "us-east-1"})
	ref, err := store.HeadVersion(context.Background(), "archive/object", "v-exact")
	if err != nil {
		t.Fatal(err)
	}
	if aws.ToString(fake.headInput.VersionId) != "v-exact" || fake.headInput.ChecksumMode != types.ChecksumModeEnabled {
		t.Fatalf("HEAD did not request the exact version/checksum metadata: %+v", fake.headInput)
	}
	if ref.VersionID != "v-exact" || ref.ContentLength != 17 || ref.RetentionMode != "COMPLIANCE" || !ref.RetainUntil.Equal(deadline) || ref.SourceSHA256Hex != strings.Repeat("a", 64) {
		t.Fatalf("unexpected exact-version metadata: %+v", ref)
	}
}

type apiCodeError string

func (e apiCodeError) Error() string     { return string(e) }
func (e apiCodeError) ErrorCode() string { return string(e) }

func TestPutIfAbsentReportsPreconditionConflict(t *testing.T) {
	fake := &fakeAPI{putErr: apiCodeError("PreconditionFailed")}
	store := newWithAPI(fake, Config{Bucket: "state", Region: "us-east-1"})
	_, err := store.PutIfAbsent(context.Background(), "partitions/p1/state.json", strings.NewReader("{}"), 2)
	if err == nil || !strings.Contains(err.Error(), ErrAlreadyExists.Error()) {
		t.Fatalf("error = %v, want ErrAlreadyExists", err)
	}
}

func TestBeginMultipartRetentionAndDefaults(t *testing.T) {
	fake := &fakeAPI{}
	store := newWithAPI(fake, Config{Bucket: "archive", Region: "us-east-1", KMSKeyID: "kms"})
	deadline := time.Now().Add(time.Hour).UTC().Truncate(time.Second)
	cp, err := store.BeginMultipart(context.Background(), MultipartOptions{
		Key: "archive/object", Size: minMultipartPartSize, SHA256Hex: strings.Repeat("a", 64), RetainUntil: deadline,
	})
	if err != nil {
		t.Fatal(err)
	}
	if cp.PartSize != DefaultMultipartPartSize || cp.UploadID != "upload-1" {
		t.Fatalf("unexpected checkpoint: %+v", cp)
	}
	if fake.createMultipartInput.ObjectLockMode != types.ObjectLockModeCompliance || !fake.createMultipartInput.ObjectLockRetainUntilDate.Equal(deadline) {
		t.Fatal("multipart initiate omitted Object Lock compliance retention")
	}
	if fake.createMultipartInput.Metadata["logvault-sha256"] != strings.Repeat("a", 64) {
		t.Fatal("multipart initiate omitted source SHA-256 metadata")
	}
	if fake.createMultipartInput.ServerSideEncryption != types.ServerSideEncryptionAwsKms {
		t.Fatal("multipart initiate omitted configured KMS encryption")
	}
}

func TestBeginMultipartCanDisableObjectLock(t *testing.T) {
	fake := &fakeAPI{}
	disabled := false
	store := newWithAPI(fake, Config{Bucket: "archive", Region: "us-east-1", ObjectLockEnabled: &disabled})
	deadline := time.Now().Add(time.Hour).UTC().Truncate(time.Second)
	cp, err := store.BeginMultipart(context.Background(), MultipartOptions{
		Key: "archive/object", Size: minMultipartPartSize, SHA256Hex: strings.Repeat("a", 64), RetainUntil: deadline,
	})
	if err != nil {
		t.Fatal(err)
	}
	if fake.createMultipartInput.ObjectLockMode != "" || fake.createMultipartInput.ObjectLockRetainUntilDate != nil {
		t.Fatal("disabled Object Lock was sent to CreateMultipartUpload")
	}
	if cp.UploadID == "" || fake.createMultipartInput.Metadata["logvault-sha256"] == "" {
		t.Fatal("multipart integrity metadata was not retained")
	}
}

func TestListPartsReconcilesStaleCheckpoint(t *testing.T) {
	fake := &fakeAPI{listPartsOut: &s3.ListPartsOutput{Parts: []types.Part{{
		PartNumber: aws.Int32(1), ETag: aws.String("etag-1"), ChecksumSHA256: aws.String("checksum-1"), Size: aws.Int64(minMultipartPartSize),
	}}}}
	store := newWithAPI(fake, Config{Bucket: "archive", Region: "us-east-1"})
	cp := testCheckpoint()
	got, err := store.ListParts(context.Background(), cp)
	if err != nil {
		t.Fatal(err)
	}
	if len(cp.Parts) != 0 || len(got.Parts) != 1 || got.Parts[0].ETag != "etag-1" {
		t.Fatalf("ListParts did not replace stale checkpoint: %+v", got.Parts)
	}
}

func TestCompleteMultipartRequiresCanonicalPartsAndConditionalCreate(t *testing.T) {
	cp := testCheckpoint()
	part := MultipartPart{Number: 1, ETag: "etag-1", ChecksumSHA256: "checksum-1", Size: cp.Size}
	cp.Parts = []MultipartPart{part}
	fake := &fakeAPI{
		listPartsOut:     &s3.ListPartsOutput{Parts: []types.Part{{PartNumber: aws.Int32(1), ETag: aws.String(part.ETag), ChecksumSHA256: aws.String(part.ChecksumSHA256), Size: aws.Int64(part.Size)}}},
		multipartHeadOut: &s3.HeadObjectOutput{VersionId: aws.String("v-mpu"), ContentLength: aws.Int64(cp.Size), ETag: aws.String("multipart-etag"), ChecksumSHA256: aws.String("composite-checksum"), Metadata: map[string]string{"logvault-sha256": cp.SHA256Hex}, ObjectLockMode: types.ObjectLockModeCompliance, ObjectLockRetainUntilDate: aws.Time(cp.RetainUntil)},
	}
	store := newWithAPI(fake, Config{Bucket: "archive", Region: "us-east-1"})
	ref, err := store.CompleteMultipart(context.Background(), cp)
	if err != nil {
		t.Fatal(err)
	}
	if aws.ToString(fake.completeInput.IfNoneMatch) != "*" || len(fake.completeInput.MultipartUpload.Parts) != 1 {
		t.Fatal("completion omitted canonical parts or If-None-Match")
	}
	if ref.VersionID != "v-mpu" || ref.SourceSHA256Hex != cp.SHA256Hex || ref.RetentionMode != "COMPLIANCE" || ref.ChecksumSHA256 != "composite-checksum" {
		t.Fatalf("unexpected verified ref: %+v", ref)
	}
}

func TestCompleteMultipartRejectsChangedVerifiedPart(t *testing.T) {
	cp := testCheckpoint()
	cp.Parts = []MultipartPart{{Number: 1, ETag: "old-etag", ChecksumSHA256: "old-checksum", Size: cp.Size}}
	fake := &fakeAPI{listPartsOut: &s3.ListPartsOutput{Parts: []types.Part{{
		PartNumber: aws.Int32(1), ETag: aws.String("new-etag"), ChecksumSHA256: aws.String("new-checksum"), Size: aws.Int64(cp.Size),
	}}}}
	store := newWithAPI(fake, Config{Bucket: "archive", Region: "us-east-1"})
	if _, err := store.CompleteMultipart(context.Background(), cp); err == nil {
		t.Fatal("completed multipart upload after verified part changed")
	}
	if fake.completeInput != nil {
		t.Fatal("sent CompleteMultipartUpload with an unverified part")
	}
}

func TestMultipartRejectsInvalidRetentionAndPartSize(t *testing.T) {
	store := newWithAPI(&fakeAPI{}, Config{Bucket: "archive", Region: "us-east-1"})
	base := MultipartOptions{Key: "archive/object", Size: minMultipartPartSize, SHA256Hex: strings.Repeat("a", 64), RetainUntil: time.Now().Add(-time.Minute)}
	if _, err := store.BeginMultipart(context.Background(), base); err == nil {
		t.Fatal("expected expired retention rejection")
	}
	base.RetainUntil = time.Now().Add(time.Hour)
	base.PartSize = minMultipartPartSize - 1
	if _, err := store.BeginMultipart(context.Background(), base); err == nil {
		t.Fatal("expected too-small part size rejection")
	}
}

func TestUploadPartRequiresSeekableExactBytesAndUsesSHA256(t *testing.T) {
	data := bytes.Repeat([]byte("p"), int(minMultipartPartSize))
	cp := testCheckpoint()
	fake := &fakeAPI{}
	store := newWithAPI(fake, Config{Bucket: "archive", Region: "us-east-1"})
	part, err := store.UploadPart(context.Background(), cp, 1, bytes.NewReader(data), int64(len(data)))
	if err != nil {
		t.Fatal(err)
	}
	want := sha256.Sum256(data)
	if part.ChecksumSHA256 != base64.StdEncoding.EncodeToString(want[:]) || aws.ToString(fake.uploadPartInput.ChecksumSHA256) != part.ChecksumSHA256 {
		t.Fatalf("part checksum mismatch: part=%q input=%q", part.ChecksumSHA256, aws.ToString(fake.uploadPartInput.ChecksumSHA256))
	}
	if _, err := store.UploadPart(context.Background(), cp, 1, io.NopCloser(strings.NewReader(string(data))), int64(len(data))); err == nil {
		t.Fatal("expected non-seekable multipart body rejection")
	}
}

func TestUploadBandwidthLimiterAccountsEveryRead(t *testing.T) {
	store := newWithAPI(&fakeAPI{}, Config{Bucket: "archive", Region: "us-east-1", UploadBytesPerSecond: 1024})
	if store.limiter == nil {
		t.Fatal("positive upload rate must enable the shared rate limiter")
	}
	unlimited := newWithAPI(&fakeAPI{}, Config{Bucket: "archive", Region: "us-east-1"})
	if unlimited.limiter != nil {
		t.Fatal("zero upload rate must leave uploads unlimited")
	}

	data := bytes.Repeat([]byte("x"), 150_000)
	limiter := &countingLimiter{}
	reader := &rateLimitedReader{ctx: context.Background(), r: bytes.NewReader(data), limiter: limiter}
	got, err := io.ReadAll(reader)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, data) || limiter.total != len(data) || limiter.calls < 2 {
		t.Fatalf("rate-limited reads copied %d bytes and charged %d in %d calls", len(got), limiter.total, limiter.calls)
	}
}

func TestConfiguredLimiterIsSharedByPutAndMultipartUploads(t *testing.T) {
	fake := &fakeAPI{}
	store := newWithAPI(fake, Config{Bucket: "archive", Region: "us-east-1", UploadBytesPerSecond: 256 << 20})
	deadline := time.Now().Add(400 * 24 * time.Hour).UTC().Truncate(time.Second)
	putBody := []byte("limited single put")
	putDigest := sha256.Sum256(putBody)
	if _, err := store.PutImmutable(context.Background(), "archive/put", bytes.NewReader(putBody), int64(len(putBody)), hex.EncodeToString(putDigest[:]), deadline); err != nil {
		t.Fatal(err)
	}
	putReader, ok := fake.putUploadBody.(*rateLimitedReader)
	if !ok {
		t.Fatalf("PutImmutable body type = %T, want *rateLimitedReader", fake.putUploadBody)
	}
	if putReader.limiter != store.limiter {
		t.Fatal("PutImmutable did not use the Store's shared limiter")
	}

	partBody := bytes.Repeat([]byte("p"), int(minMultipartPartSize))
	partDigest := sha256.Sum256(partBody)
	checkpoint := testCheckpoint()
	checkpoint.SHA256Hex = hex.EncodeToString(partDigest[:])
	if _, err := store.UploadPart(context.Background(), checkpoint, 1, bytes.NewReader(partBody), int64(len(partBody))); err != nil {
		t.Fatal(err)
	}
	partReader, ok := fake.uploadPartBody.(*rateLimitedReader)
	if !ok {
		t.Fatalf("UploadPart body type = %T, want *rateLimitedReader", fake.uploadPartBody)
	}
	if partReader.limiter != store.limiter || partReader.limiter != putReader.limiter {
		t.Fatal("single PUT and multipart upload did not share the same Store limiter")
	}
}

func TestRateLimitedReaderReturnsContextCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	reader := &rateLimitedReader{ctx: ctx, r: bytes.NewReader([]byte("payload")), limiter: contextLimiter{}}
	if _, err := reader.Read(make([]byte, 7)); !errors.Is(err, context.Canceled) {
		t.Fatalf("Read error = %v, want context.Canceled", err)
	}
}

type contextLimiter struct{}

func (contextLimiter) WaitN(ctx context.Context, _ int) error { return ctx.Err() }

type countingLimiter struct {
	total int
	calls int
}

func (l *countingLimiter) WaitN(_ context.Context, n int) error {
	l.total += n
	l.calls++
	return nil
}

func testCheckpoint() MultipartCheckpoint {
	return MultipartCheckpoint{Bucket: "archive", Key: "archive/object", UploadID: "upload-1", Size: minMultipartPartSize, PartSize: minMultipartPartSize, SHA256Hex: strings.Repeat("a", 64), RetainUntil: time.Now().Add(time.Hour).UTC().Truncate(time.Second)}
}
