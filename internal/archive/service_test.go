package archive

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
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
	wantPrefix := objectPrefix("us-east-1", "", "", "20261019", got.Committed.AttemptID)
	if got.ObjectPrefix != wantPrefix || !strings.HasPrefix(got.Committed.Manifest.Key, wantPrefix) {
		t.Fatalf("archive object prefix = %q, manifest key = %q, want prefix %q", got.ObjectPrefix, got.Committed.Manifest.Key, wantPrefix)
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

func TestLegacyArchiveStateUsesUnprefixedRegionObjectLayout(t *testing.T) {
	state := State{PartitionDate: "20261019", ActiveAttemptID: "attempt-legacy"}
	if got, want := stateObjectPrefix(state), legacyObjectPrefix("20261019", "attempt-legacy"); got != want {
		t.Fatalf("legacy object prefix = %q, want %q", got, want)
	}
	committedState := State{PartitionDate: "20261019", Committed: &CommitRef{AttemptID: "attempt-committed"}}
	if got, want := stateObjectPrefix(committedState), legacyObjectPrefix("20261019", "attempt-committed"); got != want {
		t.Fatalf("legacy committed object prefix = %q, want %q", got, want)
	}
	if got, want := objectPrefix("cluster/prod", "", "", "20261019", "attempt-new"), "region=cluster%2Fprod/partition=20261019/attempt=attempt-new/"; got != want {
		t.Fatalf("region-scoped object prefix = %q, want %q", got, want)
	}
	if got, want := objectPrefix("kind-local", "prod-vl", "vlstorage-1", "20261019", "attempt-new"), "region=kind-local/cluster=prod-vl/storage=vlstorage-1/partition=20261019/attempt=attempt-new/"; got != want {
		t.Fatalf("cluster object prefix = %q, want %q", got, want)
	}
	if got, want := partitionIdentity("kind-local", "prod-vl", "vlstorage-1", "20261019"), "kind-local/cluster=prod-vl/storage=vlstorage-1/20261019"; got != want {
		t.Fatalf("cluster partition ID = %q, want %q", got, want)
	}
}

func TestClusterArchiveUsesPerStoragePartitionAndS3Prefix(t *testing.T) {
	root := t.TempDir()
	source := &testSnapshotSource{root: root, content: []byte("shard")}
	service := testService(root, source, newTestStateStore(), newTestObjectStore())
	service.Config.ClusterName = "prod-vl"
	service.Config.StorageID = "vlstorage-1"

	state, err := service.Archive(context.Background(), "20261019")
	if err != nil {
		t.Fatal(err)
	}
	wantID := "us-east-1/cluster=prod-vl/storage=vlstorage-1/20261019"
	wantPrefix := "region=us-east-1/cluster=prod-vl/storage=vlstorage-1/partition=20261019/attempt="
	if state.PartitionID != wantID || state.ClusterName != "prod-vl" || state.StorageID != "vlstorage-1" || !strings.HasPrefix(state.ObjectPrefix, wantPrefix) {
		t.Fatalf("cluster archive identity = partition %q cluster %q storage %q prefix %q", state.PartitionID, state.ClusterName, state.StorageID, state.ObjectPrefix)
	}
	if state.Committed == nil || !strings.HasPrefix(state.Committed.Manifest.Key, wantPrefix) {
		t.Fatalf("cluster manifest key does not include its storage identity: %+v", state.Committed)
	}
}

func TestArchiveReadsRemoteSnapshotFilesWithoutLocalRoot(t *testing.T) {
	content := []byte("remote sidecar snapshot payload")
	source := &testRemoteSnapshotSource{files: map[string][]byte{"nested/partition.dat": content}}
	states := newTestStateStore()
	objects := newTestObjectStore()
	service := testService("", source, states, objects)
	service.Config.SnapshotRoot = ""

	got, err := service.Archive(context.Background(), "20261019")
	if err != nil {
		t.Fatal(err)
	}
	if got.Status != StatusCommitted || !source.deleted || source.lastDeleted != "sidecar-snapshot-20261019" {
		t.Fatalf("remote snapshot lifecycle: state=%+v deleted=%t id=%q", got, source.deleted, source.lastDeleted)
	}
	if source.lastOpenedID != source.lastListedID || source.lastOpenedPath != "nested/partition.dat" {
		t.Fatalf("opened remote file by unexpected identity: id=%q listed=%q path=%q", source.lastOpenedID, source.lastListedID, source.lastOpenedPath)
	}
	if !strings.Contains(got.Committed.Manifest.Key, "manifest.json") {
		t.Fatalf("manifest missing from committed archive: %+v", got.Committed)
	}
	var dataObject []byte
	for key, stored := range objects.values {
		if strings.Contains(key, "/data/snapshot-0000/nested/partition.dat") {
			dataObject = stored.content
		}
	}
	if !bytes.Equal(dataObject, content) {
		t.Fatalf("archived remote data = %q, want %q", dataObject, content)
	}
}

func TestArchivePacksSmallFilesAndRestoresByManifestRanges(t *testing.T) {
	root := t.TempDir()
	source := &testSnapshotSource{root: root, content: []byte("small pack payload")}
	states := newTestStateStore()
	objects := newTestObjectStore()
	service := testService(root, source, states, objects)
	service.Config.PackSmallFilesBelow = 1 << 20
	service.Config.PackTargetSize = 1 << 20
	state, err := service.Archive(context.Background(), "20261019")
	if err != nil {
		t.Fatal(err)
	}
	body, _, err := objects.Get(context.Background(), state.Committed.Manifest.Key, state.Committed.Manifest.VersionID)
	if err != nil {
		t.Fatal(err)
	}
	manifestBytes, err := io.ReadAll(body)
	_ = body.Close()
	if err != nil {
		t.Fatal(err)
	}
	var manifest Manifest
	if err := json.Unmarshal(manifestBytes, &manifest); err != nil {
		t.Fatal(err)
	}
	if manifest.SchemaVersion != 2 || len(manifest.Packs) != 1 || len(manifest.Files) != 1 || manifest.Files[0].Storage != "pack" {
		t.Fatalf("unexpected packed manifest: %+v", manifest)
	}
	destination := filepath.Join(t.TempDir(), "restored")
	if _, err := DownloadCommittedArchive(context.Background(), states, objects, state.PartitionID, destination); err != nil {
		t.Fatal(err)
	}
	got, err := os.ReadFile(filepath.Join(destination, filepath.FromSlash(manifest.Files[0].Path)))
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, source.content) {
		t.Fatalf("restored payload = %q, want %q", got, source.content)
	}
}

func TestUploadPacksRemovesEachTemporaryPackBeforeNext(t *testing.T) {
	root := t.TempDir()
	var files []localFile
	for _, name := range []string{"a", "b"} {
		filename := filepath.Join(root, name)
		if err := os.WriteFile(filename, []byte("ab"), 0o600); err != nil {
			t.Fatal(err)
		}
		files = append(files, localFile{path: filename, key: name, archivePath: name, size: 2})
	}
	objects := newTestObjectStore()
	var packUploads int
	objects.onPut = func(key string) {
		if strings.Contains(key, "/packs/") {
			packUploads++
			packs, err := filepath.Glob(filepath.Join(root, ".logvault-pack-*", "*.tar"))
			if err != nil || len(packs) != 1 {
				t.Errorf("temporary packs during upload = %v, error %v; want one", packs, err)
			}
		}
	}
	service := &Service{Config: Config{SnapshotRoot: root, PackTargetSize: 2}, Objects: objects}
	state := State{ObjectPrefix: "archive/"}
	manifest := Manifest{}
	etag := ""
	if err := service.uploadPacks(context.Background(), files, "20261019", "attempt", time.Now().Add(time.Hour), &state, &etag, &manifest); err != nil {
		t.Fatal(err)
	}
	if packUploads != 2 || len(manifest.Packs) != 2 {
		t.Fatalf("pack uploads=%d manifest packs=%d, want two", packUploads, len(manifest.Packs))
	}
}

func TestArchiveResumesMultipartPackUploadAfterFailure(t *testing.T) {
	first := bytes.Repeat([]byte("a"), 3<<20-1)
	second := bytes.Repeat([]byte("b"), 3<<20-1)
	source := &testRemoteSnapshotSource{files: map[string][]byte{"a.dat": first, "b.dat": second}}
	states := newTestStateStore()
	objects := newTestMultipartStore()
	objects.failPartNumber = 2
	service := testService("", source, states, objects)
	service.Config.SnapshotRoot = ""
	service.Config.PackSmallFilesBelow = 3 << 20
	service.Config.PackTargetSize = 7 << 20
	service.Config.MultipartThreshold = minS3UploadPartSize
	service.Config.UploadPartSize = minS3UploadPartSize

	firstState, err := service.Archive(context.Background(), "20261019")
	if err == nil || firstState.Status != StatusFailed {
		t.Fatalf("first archive = state %q, error %v; want interrupted pack upload", firstState.Status, err)
	}
	if len(firstState.Uploads) != 1 || source.deleted {
		t.Fatalf("failed pack did not retain its upload checkpoint and snapshot: uploads=%d deleted=%t", len(firstState.Uploads), source.deleted)
	}
	var checkpoint MultipartCheckpoint
	for _, checkpoint = range firstState.Uploads {
		break
	}
	if !strings.Contains(checkpoint.Key, "/packs/pack-000000.tar") || objects.partUploads[checkpoint.UploadID][1] != 1 {
		t.Fatalf("unexpected interrupted pack upload: checkpoint=%+v partUploads=%v", checkpoint, objects.partUploads)
	}
	partOneUploads := objects.partUploads[checkpoint.UploadID][1]
	// Simulate process death after the checkpoint is durable but before the
	// archive status is updated by the next lease holder.
	persisted := states.states[firstState.PartitionID]
	persisted.Status = StatusUploading
	states.states[firstState.PartitionID] = cloneTestState(persisted)

	secondState, err := service.Archive(context.Background(), "20261019")
	if err != nil {
		t.Fatal(err)
	}
	if secondState.Status != StatusCommitted || len(secondState.Uploads) != 0 || !source.deleted {
		t.Fatalf("resumed pack archive did not commit cleanly: state=%+v deleted=%t", secondState, source.deleted)
	}
	if secondState.Committed == nil || secondState.Committed.AttemptID != firstState.ActiveAttemptID {
		t.Fatalf("resumed pack changed logical attempt: first=%q committed=%+v", firstState.ActiveAttemptID, secondState.Committed)
	}
	if objects.partUploads[checkpoint.UploadID][1] != partOneUploads {
		t.Fatal("resuming packed archive re-uploaded the completed first part")
	}
	if objects.getCalls != 0 {
		t.Fatalf("verified packed multipart upload performed %d object readback GETs, want none", objects.getCalls)
	}
	destination := filepath.Join(t.TempDir(), "restored")
	if _, err := DownloadCommittedArchive(context.Background(), states, objects, secondState.PartitionID, destination); err != nil {
		t.Fatal(err)
	}
	for path, want := range map[string][]byte{"a.dat": first, "b.dat": second} {
		got, err := os.ReadFile(filepath.Join(destination, "snapshot-0000", path))
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(got, want) {
			t.Fatalf("restored %s has %d bytes, want exact %d-byte payload", path, len(got), len(want))
		}
	}
}

func TestLargeManifestUsesVerifiedFileIndexes(t *testing.T) {
	objects := newTestObjectStore()
	service := &Service{Objects: objects}
	state := State{PartitionDate: "20261019", ActiveAttemptID: "attempt-indexes", ObjectPrefix: "region=us-east-1/partition=20261019/attempt=attempt-indexes/"}
	manifest := Manifest{SchemaVersion: 2, FileCount: 100_000, Files: make([]FileEntry, 100_000)}
	for i := range manifest.Files {
		manifest.Files[i] = FileEntry{Path: fmt.Sprintf("snapshot-0000/segment-%06d-%0100d", i, i), Storage: "raw", Key: fmt.Sprintf("%sdata/%06d", state.ObjectPrefix, i), Size: 1, SHA256: strings.Repeat("a", 64)}
	}
	inline, err := json.Marshal(manifest)
	if err != nil {
		t.Fatal(err)
	}
	if len(inline) <= maxArchiveMetadataBytes {
		t.Fatalf("test manifest is only %d bytes", len(inline))
	}
	if err := service.indexManifestFiles(context.Background(), &manifest, &state, time.Now().Add(24*time.Hour)); err != nil {
		t.Fatal(err)
	}
	rootBytes, err := json.Marshal(manifest)
	if err != nil {
		t.Fatal(err)
	}
	if manifest.SchemaVersion != 3 || manifest.FileLayoutVersion != 2 || len(manifest.Files) != 0 || len(manifest.FileIndexes) < 2 || len(rootBytes) > maxArchiveMetadataBytes {
		t.Fatalf("unexpected indexed root manifest: schema=%d layout=%d indexes=%d root-bytes=%d", manifest.SchemaVersion, manifest.FileLayoutVersion, len(manifest.FileIndexes), len(rootBytes))
	}
	if err := loadManifestFileIndexes(context.Background(), objects, &manifest, state.ObjectPrefix); err != nil {
		t.Fatal(err)
	}
	if len(manifest.Files) != 100_000 || manifest.Files[99_999].Path == "" {
		t.Fatalf("restored index entries=%d", len(manifest.Files))
	}
}

func TestArchiveUsesSinglePutForFilesBelowMultipartThreshold(t *testing.T) {
	content := []byte("small snapshot file")
	source := &testRemoteSnapshotSource{files: map[string][]byte{"partition.dat": content}}
	objects := newTestMultipartStore()
	objects.returnChecksum = true
	service := testService("", source, newTestStateStore(), objects)
	service.Config.SnapshotRoot = ""

	got, err := service.Archive(context.Background(), "20261019")
	if err != nil {
		t.Fatal(err)
	}
	if got.Status != StatusCommitted {
		t.Fatalf("archive status = %s, want committed", got.Status)
	}
	if objects.beginCalls != 0 {
		t.Fatalf("small file started %d multipart uploads, want none", objects.beginCalls)
	}
	if objects.putCalls != 3 {
		t.Fatalf("PutImmutable calls = %d, want data + manifest + commit", objects.putCalls)
	}
	if objects.getCalls != 0 {
		t.Fatalf("small-file uploads performed %d readback GETs, want none with verified S3 checksum", objects.getCalls)
	}
}

func TestArchiveDoesNotPersistCompletedObjectReferences(t *testing.T) {
	source := &testRemoteSnapshotSource{files: map[string][]byte{
		"a.dat": []byte("a"), "b.dat": []byte("b"), "c.dat": []byte("c"),
	}}
	states := newTestStateStore()
	service := testService("", source, states, newTestObjectStore())
	service.Config.SnapshotRoot = ""

	got, err := service.Archive(context.Background(), "20261019")
	if err != nil {
		t.Fatal(err)
	}
	if got.Status != StatusCommitted || len(got.AttemptObjects) != 3 {
		t.Fatalf("archive state = %s with %d objects, want committed with 3 objects", got.Status, len(got.AttemptObjects))
	}
	var sawAll bool
	for _, n := range states.attemptObjectLengths {
		if n == 1 || n == 2 {
			t.Fatalf("completed object references caused an intermediate state CAS: %v", states.attemptObjectLengths)
		}
		if n == 3 {
			sawAll = true
		}
	}
	if !sawAll {
		t.Fatalf("state CAS snapshots = %v, want a later status CAS with all three in-memory refs", states.attemptObjectLengths)
	}
}

func TestArchiveResumesMultipartUploadFromRemoteSnapshotSource(t *testing.T) {
	content := bytes.Repeat([]byte("r"), int(minS3UploadPartSize)+1)
	source := &testRemoteSnapshotSource{files: map[string][]byte{"partition.dat": content}}
	states := newTestStateStore()
	objects := newTestMultipartStore()
	objects.failPartNumber = 2
	service := testService("", source, states, objects)
	service.Config.SnapshotRoot = ""
	service.Config.UploadPartSize = minS3UploadPartSize

	first, err := service.Archive(context.Background(), "20261019")
	if err == nil || len(first.Uploads) != 1 || len(first.SnapshotPaths) != 1 || first.SnapshotPaths[0] != source.snapshotID {
		t.Fatalf("remote multipart interruption was not retained: state=%+v err=%v", first, err)
	}
	checkpoint := first.Uploads["snapshot-0000/partition.dat"]
	if len(checkpoint.Parts) != 0 || len(objects.parts[checkpoint.UploadID]) != 1 || source.opens < 3 {
		t.Fatalf("first multipart S3 progress/open count: checkpoint=%+v remote-parts=%d opens=%d", checkpoint, len(objects.parts[checkpoint.UploadID]), source.opens)
	}
	persisted := states.states[first.PartitionID]
	persisted.Status = StatusUploading
	states.states[first.PartitionID] = cloneTestState(persisted)
	partOneUploads := objects.partUploads[checkpoint.UploadID][1]

	second, err := service.Archive(context.Background(), "20261019")
	if err != nil {
		t.Fatal(err)
	}
	if second.Status != StatusCommitted || len(second.Uploads) != 0 || source.created != 1 || !source.deleted {
		t.Fatalf("remote multipart retry did not complete: state=%+v created=%d deleted=%t", second, source.created, source.deleted)
	}
	if objects.partUploads[checkpoint.UploadID][1] != partOneUploads {
		t.Fatal("remote multipart resume re-uploaded completed part 1")
	}
}

func TestRemoteSnapshotPathsAreValidatedBeforeOpening(t *testing.T) {
	for _, unsafe := range []string{"", "/absolute", `C:\\absolute`, `nested\\file`, "nested//file", "nested/./file", "nested/../file"} {
		t.Run(fmt.Sprintf("%q", unsafe), func(t *testing.T) {
			source := &testRemoteSnapshotSource{files: map[string][]byte{unsafe: []byte("x")}}
			service := testService("", source, newTestStateStore(), newTestObjectStore())
			service.Config.SnapshotRoot = ""
			got, err := service.Archive(context.Background(), "20261019")
			if err == nil || got.Status != StatusFailed || source.opens != 0 {
				t.Fatalf("unsafe remote path accepted: state=%+v err=%v opens=%d", got, err, source.opens)
			}
		})
	}
}

func TestCommittedSnapshotCleanupFailureRemainsRetryable(t *testing.T) {
	root := t.TempDir()
	cleanupFailure := errors.New("injected snapshot cleanup failure")
	source := &testSnapshotSource{root: root, deleteErr: cleanupFailure}
	states := newTestStateStore()
	service := testService(root, source, states, newTestObjectStore())

	first, err := service.Archive(context.Background(), "20261019")
	if !errors.Is(err, cleanupFailure) || first.Status != StatusCommitted || first.Committed == nil || first.CleanupStatus != CleanupFailed || len(first.SnapshotPaths) != 1 {
		t.Fatalf("committed cleanup failure was not reported and retained: state=%+v err=%v", first, err)
	}

	second, err := service.Archive(context.Background(), "20261019")
	if !errors.Is(err, cleanupFailure) || errors.Is(err, ErrAlreadyCommitted) || second.CleanupStatus != CleanupFailed || len(second.SnapshotPaths) != 1 {
		t.Fatalf("retry swallowed persistent cleanup failure: state=%+v err=%v", second, err)
	}

	source.deleteErr = nil
	third, err := service.Archive(context.Background(), "20261019")
	if !errors.Is(err, ErrAlreadyCommitted) || third.CleanupStatus != CleanupSucceeded || len(third.SnapshotPaths) != 0 {
		t.Fatalf("retry did not finish cleanup before idempotent skip: state=%+v err=%v", third, err)
	}
	stored, _, err := states.Load(context.Background(), "us-east-1/20261019")
	if err != nil || stored.CleanupStatus != CleanupSucceeded || len(stored.SnapshotPaths) != 0 || !source.deleted {
		t.Fatalf("successful cleanup was not durably recorded: state=%+v deleted=%t err=%v", stored, source.deleted, err)
	}
}

func TestArchiveRejectsNegativeLocalReadRate(t *testing.T) {
	root := t.TempDir()
	service := testService(root, &testSnapshotSource{root: root}, newTestStateStore(), newTestObjectStore())
	service.Config.LocalReadBytesPerSecond = -1
	if _, err := service.Archive(context.Background(), "20261019"); err == nil || !strings.Contains(err.Error(), "local read rate") {
		t.Fatalf("Archive with negative local read rate = %v, want validation error", err)
	}
}

func TestArchiveRejectsMultipartThresholdBelowS3Minimum(t *testing.T) {
	root := t.TempDir()
	service := testService(root, &testSnapshotSource{root: root}, newTestStateStore(), newTestObjectStore())
	service.Config.MultipartThreshold = minS3UploadPartSize - 1
	if _, err := service.Archive(context.Background(), "20261019"); err == nil || !strings.Contains(err.Error(), "multipart threshold") {
		t.Fatalf("Archive with undersized multipart threshold = %v, want validation error", err)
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
	if len(prior.Parts) != 0 {
		t.Fatalf("multipart parts were persisted in state = %+v; S3 ListParts should recover them", prior.Parts)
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
	if objects.getCalls != 0 {
		t.Fatalf("verified multipart upload performed %d object readback GETs, want none", objects.getCalls)
	}
	if len(objects.completed) != 1 || objects.completed[0] != prior.Key {
		t.Fatalf("completed keys = %v, want original resumable key %q", objects.completed, prior.Key)
	}
	if second.ActiveSourceInstance != "victoria-logs-a" {
		t.Fatalf("resumed attempt source = %q, want victoria-logs-a", second.ActiveSourceInstance)
	}
	if !strings.Contains(prior.Key, "/attempt="+second.Committed.AttemptID+"/data/") {
		t.Fatalf("resumed data key %q is outside committed attempt %q", prior.Key, second.Committed.AttemptID)
	}
}

func TestArchiveRetainsMultipartCheckpointWhenCompletionStateCASFails(t *testing.T) {
	root := t.TempDir()
	source := &testSnapshotSource{root: root, content: bytes.Repeat([]byte("c"), int(minS3UploadPartSize)+1)}
	states := newTestStateStore()
	objects := newTestMultipartStore()
	service := testService(root, source, states, objects)
	service.Config.UploadPartSize = minS3UploadPartSize
	objects.onComplete = func() { states.failNextCAS = true }

	first, err := service.Archive(context.Background(), "20261019")
	if err == nil || first.Status != StatusFailed || len(first.Uploads) != 1 {
		t.Fatalf("first archive should retain its completed MPU checkpoint: state=%+v err=%v", first, err)
	}
	if len(objects.completed) != 1 {
		t.Fatalf("completed objects = %v, want one completed data object", objects.completed)
	}
	verificationFailure := errors.New("injected completed-object retention verification failure")
	objects.verifyErr = verificationFailure
	blocked, err := service.Archive(context.Background(), "20261019")
	if !errors.Is(err, verificationFailure) || len(blocked.Uploads) != 1 || blocked.Status != StatusFailed {
		t.Fatalf("failed retention verification cleared the durable checkpoint: state=%+v err=%v", blocked, err)
	}
	objects.verifyErr = nil

	second, err := service.Archive(context.Background(), "20261019")
	if err != nil {
		t.Fatal(err)
	}
	if second.Status != StatusCommitted || len(second.Uploads) != 0 || second.Committed == nil {
		t.Fatalf("retry did not recover and commit completed MPU: %+v", second)
	}
	if source.created != 1 || len(objects.completed) != 1 {
		t.Fatalf("retry recreated snapshot or retransmitted object: snapshots=%d completed=%v", source.created, objects.completed)
	}
	if objects.getCalls == 0 {
		t.Fatal("completed MPU recovery did not read back and verify the exact stored object")
	}
}

func TestArchiveSourceSwitchSupersedesAttemptAndAbortsBeforeSnapshot(t *testing.T) {
	rootA, rootB := t.TempDir(), t.TempDir()
	sourceA := &testSnapshotSource{root: rootA, content: bytes.Repeat([]byte("a"), int(minS3UploadPartSize)+1)}
	sourceB := &testSnapshotSource{root: rootB}
	states := newTestStateStore()
	objects := newTestMultipartStore()
	objects.failPartNumber = 2
	serviceA := testService(rootA, sourceA, states, objects)
	serviceA.Config.UploadPartSize = minS3UploadPartSize
	first, err := serviceA.Archive(context.Background(), "20261019")
	if err == nil || len(first.Uploads) != 1 || len(first.SnapshotPaths) != 1 {
		t.Fatalf("source A attempt did not leave resumable progress: state=%+v err=%v", first, err)
	}
	var oldCheckpoint MultipartCheckpoint
	for _, oldCheckpoint = range first.Uploads {
		break
	}
	oldAttempt := first.ActiveAttemptID
	objects.onAbort = func(id string) {
		if id != oldCheckpoint.UploadID || sourceB.created != 0 {
			t.Errorf("old MPU abort ordering mismatch: id=%q new snapshots=%d", id, sourceB.created)
		}
	}
	serviceB := testService(rootB, sourceB, states, objects)
	serviceB.Config.SourceInstance = "victoria-logs-b"
	second, err := serviceB.Archive(context.Background(), "20261019")
	if err != nil {
		t.Fatal(err)
	}
	if second.ActiveSourceInstance != "victoria-logs-b" || second.ActiveAttemptID == oldAttempt || second.Committed == nil || second.Committed.SourceInstance != "victoria-logs-b" {
		t.Fatalf("source switch did not start an independent B attempt: %+v", second)
	}
	if sourceB.created != 1 || !sourceB.deleted {
		t.Fatalf("source B snapshot lifecycle: created=%d deleted=%t", sourceB.created, sourceB.deleted)
	}
	if len(second.SupersededAttempts) != 1 {
		t.Fatalf("superseded history = %+v, want one prior attempt", second.SupersededAttempts)
	}
	superseded := second.SupersededAttempts[0]
	if superseded.AttemptID != oldAttempt || superseded.SourceInstance != "victoria-logs-a" || !reflect.DeepEqual(superseded.SnapshotPaths, first.SnapshotPaths) || superseded.Uploads["snapshot-0000/partition.dat"].UploadID != oldCheckpoint.UploadID || !superseded.MultipartCleanupComplete {
		t.Fatalf("old attempt provenance was not retained: %+v", superseded)
	}
	if _, stillActive := second.Uploads["snapshot-0000/partition.dat"]; stillActive {
		t.Fatal("old multipart checkpoint leaked into the active B attempt")
	}
}

func TestArchiveSourceSwitchFailsClosedUntilAbortRetrySucceeds(t *testing.T) {
	rootA, rootB := t.TempDir(), t.TempDir()
	sourceA := &testSnapshotSource{root: rootA, content: bytes.Repeat([]byte("a"), int(minS3UploadPartSize)+1)}
	sourceB := &testSnapshotSource{root: rootB}
	states := newTestStateStore()
	objects := newTestMultipartStore()
	objects.failPartNumber = 2
	serviceA := testService(rootA, sourceA, states, objects)
	serviceA.Config.UploadPartSize = minS3UploadPartSize
	first, err := serviceA.Archive(context.Background(), "20261019")
	if err == nil || len(first.Uploads) != 1 {
		t.Fatalf("expected interrupted MPU, state=%+v err=%v", first, err)
	}
	oldAttempt := first.ActiveAttemptID
	serviceB := testService(rootB, sourceB, states, objects)
	serviceB.Config.SourceInstance = "victoria-logs-b"
	objects.abortErr = errors.New("injected abort failure")
	blocked, err := serviceB.Archive(context.Background(), "20261019")
	if err == nil || sourceB.created != 0 || len(blocked.SnapshotPaths) != 0 || len(blocked.Uploads) != 0 {
		t.Fatalf("source switch did not fail closed: state=%+v created=%d err=%v", blocked, sourceB.created, err)
	}
	newAttempt := blocked.ActiveAttemptID
	if newAttempt == oldAttempt || len(blocked.SupersededAttempts) != 1 || blocked.SupersededAttempts[0].MultipartCleanupComplete {
		t.Fatalf("failed cleanup was not durably retained: %+v", blocked)
	}
	objects.abortErr = nil
	completed, err := serviceB.Archive(context.Background(), "20261019")
	if err != nil {
		t.Fatal(err)
	}
	if completed.ActiveAttemptID != newAttempt || sourceB.created != 1 || !completed.SupersededAttempts[0].MultipartCleanupComplete {
		t.Fatalf("retry did not clean old MPU and continue the same source attempt: state=%+v created=%d", completed, sourceB.created)
	}
}

func TestArchivePendingCommitRecoversWithoutSwitchingSource(t *testing.T) {
	root := t.TempDir()
	sourceB := &testSnapshotSource{root: root}
	states := newTestStateStore()
	objects := newTestObjectStore()
	partitionID := "us-east-1/20261019"
	manifest := ObjectRef{Bucket: "test", Key: "manifest", VersionID: "manifest-v1", Size: 1, SHA256: strings.Repeat("a", 64)}
	pending := &CommitRef{
		AttemptID: "attempt-from-a", ArchiveGeneration: 1, FencingToken: 4,
		Manifest: manifest, ManifestSHA256: strings.Repeat("b", 64), SourceInstance: "victoria-logs-a",
		DecidedAt: time.Date(2026, 10, 20, 0, 0, 0, 0, time.UTC),
	}
	states.states[partitionID] = State{
		SchemaVersion: 1, PartitionID: partitionID, Region: "us-east-1", PartitionDate: "20261019",
		Status: StatusCommitDecided, ActiveAttemptID: pending.AttemptID,
		ActiveSourceInstance: "victoria-logs-a", FencingToken: 4, PendingCommit: pending,
	}
	states.etags[partitionID] = 1
	serviceB := testService(root, sourceB, states, objects)
	serviceB.Config.SourceInstance = "victoria-logs-b"
	got, err := serviceB.Archive(context.Background(), "20261019")
	if err != nil {
		t.Fatal(err)
	}
	if got.Status != StatusCommitted || got.Committed == nil || got.Committed.AttemptID != "attempt-from-a" || got.Committed.SourceInstance != "victoria-logs-a" || got.ActiveSourceInstance != "victoria-logs-a" {
		t.Fatalf("pending commit was changed during recovery: %+v", got)
	}
	if sourceB.created != 0 || len(got.SupersededAttempts) != 0 {
		t.Fatalf("pending commit recovery tried to use source B: snapshots=%d state=%+v", sourceB.created, got)
	}
}

func testService(root string, source SnapshotSource, states StateStore, objects ObjectStore) *Service {
	return &Service{
		Config: Config{
			Region: "us-east-1", SourceInstance: "victoria-logs-a", SnapshotRoot: root,
			RetentionDays: 366, Clock: func() time.Time { return time.Date(2026, 10, 20, 0, 0, 0, 0, time.UTC) },
		},
		Source: source, States: states, Objects: objects,
		Leases: testLeaseManager{},
	}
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
	root      string
	created   int
	deleted   bool
	deleteErr error
	content   []byte
	onCreate  func()
}

type testRemoteSnapshotSource struct {
	files          map[string][]byte
	snapshotID     string
	created        int
	deleted        bool
	lastDeleted    string
	lastListedID   string
	lastOpenedID   string
	lastOpenedPath string
	opens          int
}

func (s *testRemoteSnapshotSource) CreateSnapshot(context.Context, string) ([]string, error) {
	s.created++
	if s.snapshotID == "" {
		s.snapshotID = "sidecar-snapshot-20261019"
	}
	return []string{s.snapshotID}, nil
}

func (s *testRemoteSnapshotSource) ListSnapshots(context.Context) ([]string, error) { return nil, nil }

func (s *testRemoteSnapshotSource) DeleteSnapshot(_ context.Context, snapshotID string) error {
	s.deleted = true
	s.lastDeleted = snapshotID
	return nil
}

func (s *testRemoteSnapshotSource) ListSnapshotFiles(_ context.Context, snapshotID string) ([]SnapshotFile, error) {
	s.lastListedID = snapshotID
	files := make([]SnapshotFile, 0, len(s.files))
	for path, content := range s.files {
		files = append(files, SnapshotFile{Path: path, Size: int64(len(content))})
	}
	return files, nil
}

func (s *testRemoteSnapshotSource) OpenSnapshotFile(_ context.Context, snapshotID, relativePath string) (io.ReadSeekCloser, error) {
	content, ok := s.files[relativePath]
	if !ok {
		return nil, fmt.Errorf("remote file not found: %s", relativePath)
	}
	s.lastOpenedID = snapshotID
	s.lastOpenedPath = relativePath
	s.opens++
	return &remoteReadSeekCloser{Reader: bytes.NewReader(content)}, nil
}

type remoteReadSeekCloser struct{ *bytes.Reader }

func (*remoteReadSeekCloser) Close() error { return nil }

func (s *testSnapshotSource) CreateSnapshot(context.Context, string) ([]string, error) {
	if s.onCreate != nil {
		s.onCreate()
	}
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
	if s.deleteErr != nil {
		return s.deleteErr
	}
	s.deleted = true
	return os.RemoveAll(path)
}

type testStateStore struct {
	states               map[string]State
	etags                map[string]int
	failNextCAS          bool
	attemptObjectLengths []int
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
	if s.failNextCAS {
		s.failNextCAS = false
		return "", errors.New("injected state CAS failure")
	}
	if _, ok := s.states[state.PartitionID]; !ok || etag != fmt.Sprint(s.etags[state.PartitionID]) {
		return "", ErrConflict
	}
	s.attemptObjectLengths = append(s.attemptObjectLengths, len(state.AttemptObjects))
	s.etags[state.PartitionID]++
	s.states[state.PartitionID] = cloneTestState(state)
	return fmt.Sprint(s.etags[state.PartitionID]), nil
}

func cloneTestState(state State) State {
	state.SnapshotPaths = append([]string(nil), state.SnapshotPaths...)
	state.AttemptObjects = append([]ObjectRef(nil), state.AttemptObjects...)
	state.SupersededAttempts = append([]SupersededAttempt(nil), state.SupersededAttempts...)
	for i := range state.SupersededAttempts {
		state.SupersededAttempts[i].SnapshotPaths = append([]string(nil), state.SupersededAttempts[i].SnapshotPaths...)
		state.SupersededAttempts[i].Objects = append([]ObjectRef(nil), state.SupersededAttempts[i].Objects...)
		state.SupersededAttempts[i].Uploads = cloneUploadCheckpoints(state.SupersededAttempts[i].Uploads)
	}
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
	values         map[string]storedObject
	nextVer        int
	failGet        bool
	putCalls       int
	getCalls       int
	returnChecksum bool
	onPut          func(string)
}

func newTestObjectStore() *testObjectStore {
	return &testObjectStore{values: map[string]storedObject{}}
}

func (s *testObjectStore) PutImmutable(_ context.Context, key string, body io.Reader, size int64, digest string, retainUntil time.Time) (ObjectRef, error) {
	s.putCalls++
	if s.onPut != nil {
		s.onPut(key)
	}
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
	if s.returnChecksum {
		ref.ChecksumSHA256 = base64.StdEncoding.EncodeToString(sum[:])
	}
	s.values[key] = storedObject{content: content, ref: ref, retainUntil: retainUntil}
	return ref, nil
}

func (s *testObjectStore) Get(_ context.Context, key, versionID string) (io.ReadCloser, ObjectRef, error) {
	s.getCalls++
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
	verifyErr      error
	onComplete     func()
	abortErr       error
	aborted        []string
	onAbort        func(string)
	beginCalls     int
}

func newTestMultipartStore() *testMultipartStore {
	return &testMultipartStore{
		testObjectStore: newTestObjectStore(), parts: map[string]map[int32][]byte{},
		partUploads: map[string]map[int32]int{},
	}
}

func (s *testMultipartStore) BeginMultipart(_ context.Context, checkpoint MultipartCheckpoint) (MultipartCheckpoint, error) {
	s.beginCalls++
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
		checksum := sha256.Sum256(data)
		checkpoint.Parts = append(checkpoint.Parts, MultipartPart{Number: number, ETag: fmt.Sprintf("etag-%d", number), ChecksumSHA256: base64.StdEncoding.EncodeToString(checksum[:]), Size: int64(len(data))})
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
	checksum := sha256.Sum256(data)
	return MultipartPart{Number: number, ETag: fmt.Sprintf("etag-%d", number), ChecksumSHA256: base64.StdEncoding.EncodeToString(checksum[:]), Size: size}, nil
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
	if s.onComplete != nil {
		s.onComplete()
	}
	return ref, nil
}

func (s *testMultipartStore) VerifyCompletedMultipartObject(_ context.Context, object ObjectRef, size int64, sha256Hex string, retainUntil time.Time) error {
	if s.verifyErr != nil {
		return s.verifyErr
	}
	if object.VersionID == "" || object.Size != size || object.SHA256 != sha256Hex || object.RetainUntil.Before(retainUntil) {
		return errors.New("test completed object metadata mismatch")
	}
	return nil
}

func (s *testMultipartStore) AbortMultipart(_ context.Context, checkpoint MultipartCheckpoint) error {
	if s.onAbort != nil {
		s.onAbort(checkpoint.UploadID)
	}
	if s.abortErr != nil {
		return s.abortErr
	}
	s.aborted = append(s.aborted, checkpoint.UploadID)
	delete(s.parts, checkpoint.UploadID)
	return nil
}
