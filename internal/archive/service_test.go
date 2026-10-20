package archive

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"strings"
	"testing"
	"time"
)

func TestArchiveCommitsVerifiedSnapshotAndCleansIt(t *testing.T) {
	root := t.TempDir()
	source := &testSnapshotSource{root: root}
	states := newTestStateStore()
	objects := newTestObjectStore()
	service := testService(root, source, states, objects)

	got, err := service.Archive(context.Background(), "20261019")
	if err != nil {
		t.Fatal(err)
	}
	if got.Status != StatusCommitted || got.CommittedGeneration != 1 || got.Committed == nil || got.PendingCommit != nil {
		t.Fatalf("unexpected committed state: %+v", got)
	}
	if got.Committed.Commit.VersionID == "" || got.Committed.Manifest.VersionID == "" {
		t.Fatalf("commit and manifest must reference immutable S3 versions: %+v", got.Committed)
	}
	if got.CleanupStatus != CleanupSucceeded || len(got.SnapshotPaths) != 0 || !source.deleted {
		t.Fatalf("snapshot cleanup was not persisted: state=%+v deleted=%t", got, source.deleted)
	}
	if len(objects.values) != 3 {
		t.Fatalf("stored objects = %d, want data + manifest + commit", len(objects.values))
	}
	for key, stored := range objects.values {
		if !stored.retainUntil.Equal(partitionEnd("20261019").Add(366 * 24 * time.Hour)) {
			t.Errorf("%s retain-until = %s", key, stored.retainUntil)
		}
	}

	if _, err := service.Archive(context.Background(), "20261019"); !errors.Is(err, ErrAlreadyCommitted) {
		t.Fatalf("repeat archive error = %v, want ErrAlreadyCommitted", err)
	}
	state, _, err := states.Load(context.Background(), "us-east-1/20261019")
	if err != nil {
		t.Fatal(err)
	}
	if state.Status != StatusCommitted {
		t.Fatalf("duplicate request left committed state in %q", state.Status)
	}
}

func TestArchiveUploadFailurePreservesSnapshot(t *testing.T) {
	root := t.TempDir()
	source := &testSnapshotSource{root: root}
	states := newTestStateStore()
	objects := newTestObjectStore()
	objects.failGet = true
	service := testService(root, source, states, objects)

	got, err := service.Archive(context.Background(), "20261019")
	if err == nil {
		t.Fatal("Archive succeeded despite failed remote verification")
	}
	if source.deleted {
		t.Fatal("snapshot was deleted after upload verification failed")
	}
	if got.Status != StatusFailed || len(got.SnapshotPaths) != 1 {
		t.Fatalf("failure did not preserve retry state and snapshot: %+v", got)
	}
	state, _, loadErr := states.Load(context.Background(), "us-east-1/20261019")
	if loadErr != nil {
		t.Fatal(loadErr)
	}
	if state.Status != StatusFailed || len(state.SnapshotPaths) != 1 {
		t.Fatalf("failure state was not durable: %+v", state)
	}
}

func TestArchiveReplacementRequiresLateDataProofWithoutMutatingCommit(t *testing.T) {
	root := t.TempDir()
	source := &testSnapshotSource{root: root}
	states := newTestStateStore()
	objects := newTestObjectStore()
	service := testService(root, source, states, objects)

	if _, err := service.Archive(context.Background(), "20261019"); err != nil {
		t.Fatal(err)
	}
	before, _, err := states.Load(context.Background(), "us-east-1/20261019")
	if err != nil {
		t.Fatal(err)
	}
	service.Config.AllowReplacement = true
	service.Completeness = testCompleteness{}

	got, err := service.Archive(context.Background(), "20261019")
	if !errors.Is(err, ErrLateDataNotVerified) {
		t.Fatalf("replacement error = %v, want ErrLateDataNotVerified", err)
	}
	if got.CommittedGeneration != before.CommittedGeneration || got.Committed == nil || got.Committed.AttemptID != before.Committed.AttemptID {
		t.Fatalf("rejected replacement did not return the authoritative commit: %+v", got)
	}
	after, _, err := states.Load(context.Background(), "us-east-1/20261019")
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(after, before) {
		t.Fatalf("rejected replacement mutated committed state:\nbefore=%+v\nafter=%+v", before, after)
	}
	if source.created != 1 || len(objects.values) != 3 {
		t.Fatalf("rejected replacement created artifacts: snapshots=%d objects=%d", source.created, len(objects.values))
	}
}

func TestArchiveReplacementCommitsWithLateDataProof(t *testing.T) {
	root := t.TempDir()
	source := &testSnapshotSource{root: root}
	states := newTestStateStore()
	objects := newTestObjectStore()
	service := testService(root, source, states, objects)

	if _, err := service.Archive(context.Background(), "20261019"); err != nil {
		t.Fatal(err)
	}
	service.Config.AllowReplacement = true
	service.Completeness = testCompleteness{lateDataRef: "ledger://late-data/20261019/batch-7"}

	got, err := service.Archive(context.Background(), "20261019")
	if err != nil {
		t.Fatal(err)
	}
	if got.Status != StatusCommitted || got.CommittedGeneration != 2 || got.Committed == nil || got.Committed.ArchiveGeneration != 2 {
		t.Fatalf("replacement did not commit generation 2: %+v", got)
	}
	manifest := objects.values[got.Committed.Manifest.Key].content
	if !bytes.Contains(manifest, []byte(`"late_data_ref":"ledger://late-data/20261019/batch-7"`)) {
		t.Fatalf("replacement manifest does not retain its late-data ledger reference: %s", manifest)
	}
}

func TestArchiveResumesMultipartUploadAfterFailure(t *testing.T) {
	root := t.TempDir()
	source := &testSnapshotSource{root: root, content: bytes.Repeat([]byte("p"), int(minS3UploadPartSize)+1)}
	states := newTestStateStore()
	objects := newTestMultipartStore()
	objects.failPartNumber = 2
	service := testService(root, source, states, objects)
	service.Config.UploadPartSize = minS3UploadPartSize

	first, err := service.Archive(context.Background(), "20261019")
	if err == nil || first.Status != StatusFailed {
		t.Fatalf("first archive = state %q, error %v; want failed upload", first.Status, err)
	}
	if source.deleted || source.created != 1 || len(first.Uploads) != 1 {
		t.Fatalf("interrupted upload did not retain snapshot/checkpoint: deleted=%t created=%d uploads=%d", source.deleted, source.created, len(first.Uploads))
	}
	var prior MultipartCheckpoint
	for _, prior = range first.Uploads {
		break
	}
	if len(prior.Parts) != 1 || prior.Parts[0].Number != 1 {
		t.Fatalf("persisted multipart progress = %+v, want completed part 1", prior.Parts)
	}
	partOneUploads := objects.partUploads[prior.UploadID][1]
	// A hard process death leaves the last persisted progress status in the
	// state store; the next lease holder must keep the logical attempt ID too.
	persisted := states.states[first.PartitionID]
	persisted.Status = StatusUploading
	states.states[first.PartitionID] = cloneTestState(persisted)

	second, err := service.Archive(context.Background(), "20261019")
	if err != nil {
		t.Fatal(err)
	}
	if second.Status != StatusCommitted || len(second.Uploads) != 0 || source.created != 1 || !source.deleted {
		t.Fatalf("resumed archive did not finish cleanly: state=%+v created=%d deleted=%t", second, source.created, source.deleted)
	}
	if second.Committed == nil || second.Committed.AttemptID != first.ActiveAttemptID {
		t.Fatalf("resumed multipart upload must keep its logical attempt ID: first=%q committed=%+v", first.ActiveAttemptID, second.Committed)
	}
	if second.FencingToken <= first.FencingToken {
		t.Fatalf("takeover fencing token did not advance: first=%d second=%d", first.FencingToken, second.FencingToken)
	}
	if objects.partUploads[prior.UploadID][1] != partOneUploads {
		t.Fatal("resume re-uploaded an already completed multipart part")
	}
	if len(objects.completed) != 1 || objects.completed[0] != prior.Key {
		t.Fatalf("completed keys = %v, want original resumable key %q", objects.completed, prior.Key)
	}
	if !strings.Contains(prior.Key, "/attempt="+second.Committed.AttemptID+"/data/") {
		t.Fatalf("resumed data key %q is outside committed attempt %q", prior.Key, second.Committed.AttemptID)
	}
}

func testService(root string, source SnapshotSource, states StateStore, objects ObjectStore) *Service {
	return &Service{
		Config: Config{
			Region: "us-east-1", SourceInstance: "victoria-logs-a", SnapshotRoot: root,
			RetentionDays: 366, Clock: func() time.Time { return time.Date(2026, 10, 20, 0, 0, 0, 0, time.UTC) },
		},
		Source: source, States: states, Objects: objects,
		Leases: testLeaseManager{}, Completeness: testCompleteness{},
	}
}

type testCompleteness struct {
	lateDataRef string
}

func (c testCompleteness) Verify(context.Context, string, string) (CompletenessProof, error) {
	return CompletenessProof{LedgerRef: "ledger://batch/20261019", LateDataRef: c.lateDataRef, Verified: true}, nil
}

type testLeaseManager struct{}

func (testLeaseManager) Acquire(context.Context, string) (ArchiveLease, error) {
	return testLease{}, nil
}

type testLease struct{}

func (testLease) Context() context.Context      { return context.Background() }
func (testLease) Renew(context.Context) error   { return nil }
func (testLease) Release(context.Context) error { return nil }
func (testLease) Identity() string              { return "test" }
func (testLease) FenceToken() int64             { return 1 }

type testSnapshotSource struct {
	root    string
	created int
	deleted bool
	content []byte
}

func (s *testSnapshotSource) CreateSnapshot(context.Context, string) ([]string, error) {
	s.created++
	path := filepath.Join(s.root, fmt.Sprintf("snapshot-%d", s.created))
	if err := os.MkdirAll(path, 0o700); err != nil {
		return nil, err
	}
	content := s.content
	if content == nil {
		content = []byte("verified archive payload")
	}
	if err := os.WriteFile(filepath.Join(path, "partition.dat"), content, 0o600); err != nil {
		return nil, err
	}
	return []string{path}, nil
}

func (s *testSnapshotSource) ListSnapshots(context.Context) ([]string, error) { return nil, nil }

func (s *testSnapshotSource) DeleteSnapshot(_ context.Context, path string) error {
	s.deleted = true
	return os.RemoveAll(path)
}

type testStateStore struct {
	states map[string]State
	etags  map[string]int
}

func newTestStateStore() *testStateStore {
	return &testStateStore{states: map[string]State{}, etags: map[string]int{}}
}

func (s *testStateStore) Load(_ context.Context, partitionID string) (State, string, error) {
	state, ok := s.states[partitionID]
	if !ok {
		return State{}, "", ErrNotFound
	}
	return cloneTestState(state), fmt.Sprint(s.etags[partitionID]), nil
}

func (s *testStateStore) Create(_ context.Context, state State) (string, error) {
	if _, ok := s.states[state.PartitionID]; ok {
		return "", ErrConflict
	}
	s.states[state.PartitionID] = cloneTestState(state)
	s.etags[state.PartitionID] = 1
	return "1", nil
}

func (s *testStateStore) CompareAndSwap(_ context.Context, state State, etag string) (string, error) {
	if _, ok := s.states[state.PartitionID]; !ok || etag != fmt.Sprint(s.etags[state.PartitionID]) {
		return "", ErrConflict
	}
	s.etags[state.PartitionID]++
	s.states[state.PartitionID] = cloneTestState(state)
	return fmt.Sprint(s.etags[state.PartitionID]), nil
}

func cloneTestState(state State) State {
	state.SnapshotPaths = append([]string(nil), state.SnapshotPaths...)
	if state.Committed != nil {
		committed := *state.Committed
		state.Committed = &committed
	}
	if state.PendingCommit != nil {
		pending := *state.PendingCommit
		state.PendingCommit = &pending
	}
	if state.Uploads != nil {
		uploads := make(map[string]MultipartCheckpoint, len(state.Uploads))
		for key, checkpoint := range state.Uploads {
			checkpoint.Parts = append([]MultipartPart(nil), checkpoint.Parts...)
			uploads[key] = checkpoint
		}
		state.Uploads = uploads
	}
	return state
}

type storedObject struct {
	content     []byte
	ref         ObjectRef
	retainUntil time.Time
}

type testObjectStore struct {
	values  map[string]storedObject
	nextVer int
	failGet bool
}

func newTestObjectStore() *testObjectStore {
	return &testObjectStore{values: map[string]storedObject{}}
}

func (s *testObjectStore) PutImmutable(_ context.Context, key string, body io.Reader, size int64, digest string, retainUntil time.Time) (ObjectRef, error) {
	if _, ok := s.values[key]; ok {
		return ObjectRef{}, ErrObjectAlreadyExists
	}
	content, err := io.ReadAll(body)
	if err != nil {
		return ObjectRef{}, err
	}
	if int64(len(content)) != size {
		return ObjectRef{}, errors.New("unexpected test object size")
	}
	sum := sha256.Sum256(content)
	if hex.EncodeToString(sum[:]) != digest {
		return ObjectRef{}, errors.New("unexpected test object checksum")
	}
	s.nextVer++
	ref := ObjectRef{Bucket: "test", Key: key, VersionID: fmt.Sprint(s.nextVer), Size: size, SHA256: digest, RetainUntil: retainUntil}
	s.values[key] = storedObject{content: content, ref: ref, retainUntil: retainUntil}
	return ref, nil
}

func (s *testObjectStore) Get(_ context.Context, key, versionID string) (io.ReadCloser, ObjectRef, error) {
	if s.failGet {
		return nil, ObjectRef{}, errors.New("test remote read failure")
	}
	object, ok := s.values[key]
	if !ok {
		return nil, ObjectRef{}, ErrNotFound
	}
	if versionID != "" && versionID != object.ref.VersionID {
		return nil, ObjectRef{}, ErrNotFound
	}
	return io.NopCloser(bytes.NewReader(object.content)), object.ref, nil
}

type testMultipartStore struct {
	*testObjectStore
	parts          map[string]map[int32][]byte
	partUploads    map[string]map[int32]int
	failPartNumber int32
	failedOnce     bool
	completed      []string
}

func newTestMultipartStore() *testMultipartStore {
	return &testMultipartStore{
		testObjectStore: newTestObjectStore(), parts: map[string]map[int32][]byte{},
		partUploads: map[string]map[int32]int{},
	}
}

func (s *testMultipartStore) BeginMultipart(_ context.Context, checkpoint MultipartCheckpoint) (MultipartCheckpoint, error) {
	s.nextVer++
	checkpoint.Bucket = "test"
	checkpoint.UploadID = fmt.Sprint(s.nextVer)
	if checkpoint.PartSize <= 0 {
		return MultipartCheckpoint{}, errors.New("part size is required")
	}
	s.parts[checkpoint.UploadID] = map[int32][]byte{}
	s.partUploads[checkpoint.UploadID] = map[int32]int{}
	return checkpoint, nil
}

func (s *testMultipartStore) ListMultipartParts(_ context.Context, checkpoint MultipartCheckpoint) (MultipartCheckpoint, error) {
	parts, ok := s.parts[checkpoint.UploadID]
	if !ok {
		return MultipartCheckpoint{}, ErrMultipartUploadNotFound
	}
	checkpoint.Parts = nil
	for number, data := range parts {
		checkpoint.Parts = append(checkpoint.Parts, MultipartPart{Number: number, ETag: fmt.Sprintf("etag-%d", number), ChecksumSHA256: "test-checksum", Size: int64(len(data))})
	}
	sort.Slice(checkpoint.Parts, func(i, j int) bool { return checkpoint.Parts[i].Number < checkpoint.Parts[j].Number })
	return checkpoint, nil
}

func (s *testMultipartStore) UploadMultipartPart(_ context.Context, checkpoint MultipartCheckpoint, number int32, body io.Reader, size int64) (MultipartPart, error) {
	if number == s.failPartNumber && !s.failedOnce {
		s.failedOnce = true
		return MultipartPart{}, errors.New("injected part failure")
	}
	data, err := io.ReadAll(body)
	if err != nil {
		return MultipartPart{}, err
	}
	if int64(len(data)) != size {
		return MultipartPart{}, errors.New("incorrect part length")
	}
	s.parts[checkpoint.UploadID][number] = data
	s.partUploads[checkpoint.UploadID][number]++
	return MultipartPart{Number: number, ETag: fmt.Sprintf("etag-%d", number), ChecksumSHA256: "test-checksum", Size: size}, nil
}

func (s *testMultipartStore) CompleteMultipart(_ context.Context, checkpoint MultipartCheckpoint) (ObjectRef, error) {
	parts, ok := s.parts[checkpoint.UploadID]
	if !ok {
		return ObjectRef{}, ErrMultipartUploadNotFound
	}
	var content []byte
	for number := int32(1); ; number++ {
		part, exists := parts[number]
		if !exists {
			break
		}
		content = append(content, part...)
	}
	if int64(len(content)) != checkpoint.Size {
		return ObjectRef{}, errors.New("multipart object size mismatch")
	}
	checksum := sha256.Sum256(content)
	if hex.EncodeToString(checksum[:]) != checkpoint.SHA256 {
		return ObjectRef{}, errors.New("multipart object checksum mismatch")
	}
	ref, err := s.testObjectStore.PutImmutable(context.Background(), checkpoint.Key, bytes.NewReader(content), int64(len(content)), checkpoint.SHA256, checkpoint.RetainUntil)
	if err != nil {
		return ObjectRef{}, err
	}
	s.completed = append(s.completed, checkpoint.Key)
	delete(s.parts, checkpoint.UploadID)
	return ref, nil
}
