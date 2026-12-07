package archive

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/url"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"golang.org/x/time/rate"
)

type Config struct {
	EncryptionKey           []byte
	Region                  string
	ClusterName             string
	StorageID               string
	SourceInstance          string
	SnapshotRoot            string
	RetentionDays           int
	UploadPartSize          int64
	MultipartThreshold      int64
	PackSmallFilesBelow     int64
	PackTargetSize          int64
	LocalReadBytesPerSecond int64
	Clock                   func() time.Time
}

const (
	minS3UploadPartSize       int64 = 5 << 20
	maxS3UploadPartSize       int64 = 5 << 30
	maxManifestIndexBytes     int   = 8 << 20
	defaultMultipartThreshold int64 = minS3UploadPartSize
)

type Service struct {
	Config  Config
	Source  SnapshotSource
	Objects ObjectStore
	States  StateStore
	Leases  LeaseManager
}

func (s *Service) Archive(ctx context.Context, partitionDate string) (State, error) {
	if err := s.validate(partitionDate); err != nil {
		return State{}, err
	}
	partitionID := partitionIdentity(s.Config.Region, s.Config.ClusterName, s.Config.StorageID, partitionDate)
	attemptID, err := randomID()
	if err != nil {
		return State{}, err
	}
	lease, err := s.Leases.Acquire(ctx, partitionID)
	if err != nil {
		return State{}, fmt.Errorf("acquire partition lease: %w", err)
	}
	defer func() { _ = lease.Release(context.Background()) }()
	leaseCtx, cancelLeaseCtx := context.WithCancel(ctx)
	stopLeaseWatch := context.AfterFunc(lease.Context(), cancelLeaseCtx)
	defer func() {
		stopLeaseWatch()
		cancelLeaseCtx()
	}()
	ctx = leaseCtx
	if s.Config.LocalReadBytesPerSecond > 0 {
		ctx = withLocalReadLimiter(ctx, rate.NewLimiter(rate.Limit(s.Config.LocalReadBytesPerSecond), localReadLimiterBurst))
	}

	// A durable commit decision always wins over the source selected by this
	// invocation. Finish that exact attempt before considering source changes.
	existing, existingETag, loadErr := s.States.Load(ctx, partitionID)
	if loadErr == nil && existing.PendingCommit != nil {
		committed, recoverErr := s.recoverCommit(ctx, existing, existingETag)
		if recoverErr != nil {
			return committed, recoverErr
		}
		if existing.ActiveSourceInstance != s.Config.SourceInstance {
			return committed, nil
		}
		return s.cleanupSnapshots(ctx, committed)
	}
	if loadErr != nil && !errors.Is(loadErr, ErrNotFound) {
		return State{}, loadErr
	}
	hasExisting := loadErr == nil
	if hasExisting && existing.Status == StatusNeedsReconciliation {
		return existing, ErrNeedsReconciliation
	}

	if hasExisting {
		// A committed partition is immutable. Late arrivals require an
		// operator-driven reconciliation instead of an automatic replacement.
		if existing.CommittedGeneration > 0 && existing.PendingCommit == nil {
			if existing.ActiveSourceInstance == s.Config.SourceInstance && len(existing.SnapshotPaths) > 0 {
				cleaned, cleanupErr := s.cleanupSnapshots(ctx, existing)
				if cleanupErr != nil {
					return cleaned, fmt.Errorf("cleanup committed snapshot: %w", cleanupErr)
				}
				existing = cleaned
			}
			return existing, ErrAlreadyCommitted
		}
	}

	state, etag, attemptID, err := s.loadOrCreate(ctx, partitionID, partitionDate, attemptID, lease.FenceToken(), s.Config.SourceInstance)
	if err != nil {
		return State{}, err
	}
	if err := s.cleanupSupersededUploads(ctx, &state, &etag); err != nil {
		return state, fmt.Errorf("clean superseded source uploads: %w", err)
	}
	if state.CommittedGeneration > 0 {
		return State{}, ErrAlreadyCommitted
	}

	// A failed attempt keeps its snapshot until a commit exists. Reuse those
	// exact files on retry so multipart checkpoints still refer to the same
	// bytes and the source does not need to manufacture another snapshot.
	snapshotPaths := append([]string(nil), state.SnapshotPaths...)
	if len(snapshotPaths) == 0 {
		snapshotPaths, err = s.Source.CreateSnapshot(ctx, partitionDate)
		if err != nil {
			return s.fail(ctx, state, etag, fmt.Errorf("create VictoriaLogs snapshot: %w", err))
		}
	}
	if len(snapshotPaths) == 0 {
		return s.fail(ctx, state, etag, errors.New("VictoriaLogs returned no snapshot paths"))
	}

	state.SnapshotPaths = append([]string(nil), snapshotPaths...)
	state.Status = StatusSnapshotted
	state.UpdatedAt = s.now()
	etag, err = s.States.CompareAndSwap(ctx, state, etag)
	if err != nil {
		return State{}, fmt.Errorf("record snapshot state: %w", err)
	}

	state.Status = StatusUploading
	state.UpdatedAt = s.now()
	etag, err = s.States.CompareAndSwap(ctx, state, etag)
	if err != nil {
		return State{}, fmt.Errorf("record upload attempt: %w", err)
	}

	archiveGeneration := state.CommittedGeneration + 1
	retainUntil := partitionEnd(partitionDate).Add(time.Duration(s.Config.RetentionDays) * 24 * time.Hour)
	manifest := Manifest{
		SchemaVersion: 1, Project: "LogVault", Region: s.Config.Region,
		ClusterName: s.Config.ClusterName, StorageID: s.Config.StorageID,
		Partition: partitionDate, PartitionID: partitionID,
		SourceInstance: s.Config.SourceInstance, AttemptID: attemptID,
		ArchiveGeneration: archiveGeneration, FencingToken: state.FencingToken,
		RetainUntil: retainUntil, Files: []FileEntry{}, CreatedAt: s.now(),
	}
	if len(s.Config.EncryptionKey) != 0 {
		manifest.Encryption = encryptionFormat
	}
	var snapshotFiles []localFile
	for snapshotIndex, snapshotPath := range snapshotPaths {
		files, walkErr := s.snapshotFiles(ctx, snapshotPath)
		if walkErr != nil {
			return s.fail(ctx, state, etag, walkErr)
		}
		for _, file := range files {
			file.archivePath = fmt.Sprintf("snapshot-%04d/%s", snapshotIndex, file.key)
			snapshotFiles = append(snapshotFiles, file)
		}
	}
	if manifest.Encryption != "" {
		tempDir, err := os.MkdirTemp("", "logvault-encrypted-*")
		if err != nil {
			return s.fail(ctx, state, etag, err)
		}
		defer os.RemoveAll(tempDir)
		for i, file := range snapshotFiles {
			input, err := s.openSnapshotFile(ctx, file)
			if err != nil {
				return s.fail(ctx, state, etag, err)
			}
			name := filepath.Join(tempDir, fmt.Sprintf("%08d", i))
			size, encErr := encryptFile(ctx, input, name, s.Config.EncryptionKey, stateObjectPrefix(state)+file.archivePath, file.size)
			closeErr := input.Close()
			if encErr != nil || closeErr != nil {
				return s.fail(ctx, state, etag, errors.Join(encErr, closeErr))
			}
			snapshotFiles[i].path, snapshotFiles[i].size, snapshotFiles[i].remote = name, size, false
		}
	}
	packThreshold := s.Config.PackSmallFilesBelow
	if packThreshold > 0 {
		manifest.SchemaVersion = 2
		var rawFiles, smallFiles []localFile
		for _, file := range snapshotFiles {
			if file.size < packThreshold {
				smallFiles = append(smallFiles, file)
			} else {
				rawFiles = append(rawFiles, file)
			}
		}
		for _, file := range rawFiles {
			ref, putErr := s.uploadFile(ctx, partitionDate, attemptID, retainUntil, file.archivePath, file, &state, &etag)
			if putErr != nil {
				return s.fail(ctx, state, etag, putErr)
			}
			manifest.Files = append(manifest.Files, FileEntry{
				Key: ref.Key, Path: file.archivePath, Storage: "raw", Size: ref.Size, SHA256: ref.SHA256,
				VersionID: ref.VersionID, RetainUntil: ref.RetainUntil,
			})
			state.AttemptObjects = appendObjectRef(state.AttemptObjects, ref)
		}
		if err := s.uploadPacks(ctx, smallFiles, partitionDate, attemptID, retainUntil, &state, &etag, &manifest); err != nil {
			return s.fail(ctx, state, etag, err)
		}
	} else {
		for _, file := range snapshotFiles {
			ref, putErr := s.uploadFile(ctx, partitionDate, attemptID, retainUntil, file.archivePath, file, &state, &etag)
			if putErr != nil {
				return s.fail(ctx, state, etag, putErr)
			}
			manifest.Files = append(manifest.Files, FileEntry{
				Key: ref.Key, Size: ref.Size, SHA256: ref.SHA256,
				VersionID: ref.VersionID, RetainUntil: ref.RetainUntil,
			})
			state.AttemptObjects = appendObjectRef(state.AttemptObjects, ref)
		}
	}
	sort.Slice(manifest.Files, func(i, j int) bool { return manifest.Files[i].Key < manifest.Files[j].Key })
	if len(manifest.Files) == 0 {
		return s.fail(ctx, state, etag, errors.New("snapshot contains no regular files"))
	}
	manifest.FileCount = len(manifest.Files)
	manifest.Verified = true
	state.Status = StatusVerified
	state.UpdatedAt = s.now()
	etag, err = s.States.CompareAndSwap(ctx, state, etag)
	if err != nil {
		return State{}, fmt.Errorf("record verified archive: %w", err)
	}

	if err := s.indexManifestFiles(ctx, &manifest, &state, retainUntil); err != nil {
		return s.fail(ctx, state, etag, fmt.Errorf("write manifest file indexes: %w", err))
	}
	manifestBytes, err := json.Marshal(manifest)
	if err != nil {
		return State{}, fmt.Errorf("encode manifest: %w", err)
	}
	if len(manifestBytes) > maxArchiveMetadataBytes {
		return s.fail(ctx, state, etag, fmt.Errorf("root manifest exceeds %d MiB metadata limit", maxArchiveMetadataBytes>>20))
	}
	manifestKey := stateObjectPrefix(state) + "manifest.json"
	manifestRef, err := s.putImmutable(ctx, manifestKey, manifestBytes, retainUntil)
	if err != nil {
		return s.fail(ctx, state, etag, fmt.Errorf("upload manifest: %w", err))
	}
	state.Status = StatusUploaded
	state.UpdatedAt = s.now()
	etag, err = s.States.CompareAndSwap(ctx, state, etag)
	if err != nil {
		return State{}, fmt.Errorf("record uploaded archive: %w", err)
	}

	manifestHash := sha256Hex(manifestBytes)
	state.PendingCommit = &CommitRef{
		AttemptID: attemptID, ArchiveGeneration: archiveGeneration,
		FencingToken: state.FencingToken, Manifest: manifestRef,
		ManifestSHA256: manifestHash, SourceInstance: s.Config.SourceInstance,
		DecidedAt: s.now(),
	}
	state.Status = StatusCommitDecided
	state.UpdatedAt = s.now()
	etag, err = s.States.CompareAndSwap(ctx, state, etag)
	if err != nil {
		return State{}, fmt.Errorf("decide archive commit: %w", err)
	}
	committed, err := s.recoverCommit(ctx, state, etag)
	if err != nil {
		return committed, err
	}
	return s.cleanupSnapshots(ctx, committed)
}

func (s *Service) indexManifestFiles(ctx context.Context, manifest *Manifest, state *State, retainUntil time.Time) error {
	inline, err := json.Marshal(manifest)
	if err != nil {
		return err
	}
	if len(inline) <= maxArchiveMetadataBytes {
		return nil
	}
	layoutVersion := 1
	if manifest.SchemaVersion == 2 {
		layoutVersion = 2
	}
	files := manifest.Files
	manifest.Files = nil
	manifest.SchemaVersion = 3
	manifest.FileLayoutVersion = layoutVersion
	var batch []FileEntry
	var batchBytes int
	flush := func() error {
		if len(batch) == 0 {
			return nil
		}
		body, err := json.Marshal(struct {
			SchemaVersion int         `json:"schema_version"`
			Files         []FileEntry `json:"files"`
		}{1, batch})
		if err != nil {
			return err
		}
		if len(body) > maxManifestIndexBytes {
			return fmt.Errorf("file index exceeds %d MiB limit", maxManifestIndexBytes>>20)
		}
		key := fmt.Sprintf("%sindexes/files-%06d.json", stateObjectPrefix(*state), len(manifest.FileIndexes))
		ref, err := s.putImmutable(ctx, key, body, retainUntil)
		if err != nil {
			return fmt.Errorf("upload file index %s: %w", key, err)
		}
		manifest.FileIndexes = append(manifest.FileIndexes, FileIndexRef{
			Key: ref.Key, VersionID: ref.VersionID, Size: ref.Size,
			SHA256: ref.SHA256, FileCount: len(batch), RetainUntil: ref.RetainUntil,
		})
		batch = nil
		batchBytes = 0
		return nil
	}
	for _, entry := range files {
		encoded, err := json.Marshal(entry)
		if err != nil {
			return err
		}
		if len(batch) > 0 && batchBytes+len(encoded)+1 > maxManifestIndexBytes-1024 {
			if err := flush(); err != nil {
				return err
			}
		}
		batch = append(batch, entry)
		batchBytes += len(encoded) + 1
	}
	if err := flush(); err != nil {
		return err
	}
	return nil
}

func (s *Service) uploadPacks(ctx context.Context, files []localFile, partitionDate, attemptID string, retainUntil time.Time, state *State, etag *string, manifest *Manifest) error {
	if len(files) == 0 {
		return nil
	}
	target := s.Config.PackTargetSize
	if target <= 0 {
		target = 64 << 20
	}
	tempRoot := os.TempDir()
	if s.Config.SnapshotRoot != "" {
		tempRoot = s.Config.SnapshotRoot
	}
	tempDir, err := os.MkdirTemp(tempRoot, ".logvault-pack-*")
	if err != nil {
		return fmt.Errorf("create pack temporary directory: %w", err)
	}
	defer os.RemoveAll(tempDir)
	var group []localFile
	var groupBytes int64
	packIndex := 0
	flush := func() error {
		if len(group) == 0 {
			return nil
		}
		id := fmt.Sprintf("pack-%06d", packIndex)
		filename := filepath.Join(tempDir, id+".tar")
		sources := make([]packSource, 0, len(group))
		for _, item := range group {
			item := item
			sources = append(sources, packSource{path: item.archivePath, size: item.size, open: func() (io.ReadCloser, error) {
				return s.openSnapshotFile(ctx, item)
			}})
		}
		packed, err := writeTarPack(filename, sources)
		if err != nil {
			return err
		}
		packFile := localFile{path: filename, key: "packs/" + id + ".tar", size: packed.size}
		ref, err := s.uploadFile(ctx, partitionDate, attemptID, retainUntil, packFile.key, packFile, state, etag)
		if err != nil {
			return fmt.Errorf("upload pack %s: %w", id, err)
		}
		manifest.Packs = append(manifest.Packs, PackEntry{ID: id, Key: ref.Key, VersionID: ref.VersionID, Size: ref.Size, SHA256: packed.sha256, RetainUntil: ref.RetainUntil})
		for _, entry := range packed.files {
			manifest.Files = append(manifest.Files, FileEntry{Path: entry.path, Storage: "pack", PackID: id, Offset: entry.offset, Length: entry.length, Size: entry.size, SHA256: entry.sha256})
		}
		state.AttemptObjects = appendObjectRef(state.AttemptObjects, ref)
		if err := os.Remove(filename); err != nil {
			return fmt.Errorf("remove uploaded pack %s: %w", id, err)
		}
		packIndex++
		group = nil
		groupBytes = 0
		return nil
	}
	for _, file := range files {
		if len(group) > 0 && groupBytes+file.size > target {
			if err := flush(); err != nil {
				return err
			}
		}
		group = append(group, file)
		groupBytes += file.size
	}
	return flush()
}

func (s *Service) recoverCommit(ctx context.Context, state State, etag string) (State, error) {
	pending := state.PendingCommit
	if pending == nil {
		return state, errors.New("no pending commit to recover")
	}
	markerKey := stateObjectPrefix(state) + "commit.json"
	marker, err := json.Marshal(struct {
		SchemaVersion  int       `json:"schema_version"`
		PartitionID    string    `json:"partition_id"`
		Region         string    `json:"region"`
		Partition      string    `json:"partition"`
		AttemptID      string    `json:"attempt_id"`
		Generation     int64     `json:"archive_generation"`
		FencingToken   int64     `json:"fencing_token"`
		Manifest       ObjectRef `json:"manifest"`
		ManifestSHA256 string    `json:"manifest_sha256"`
	}{1, state.PartitionID, state.Region, state.PartitionDate, pending.AttemptID, pending.ArchiveGeneration, pending.FencingToken, pending.Manifest, pending.ManifestSHA256})
	if err != nil {
		return state, fmt.Errorf("encode commit marker: %w", err)
	}
	markerRef, err := s.putImmutable(ctx, markerKey, marker, pending.Manifest.RetainUntil)
	if errors.Is(err, ErrObjectAlreadyExists) {
		body, existing, getErr := s.Objects.Get(ctx, markerKey, "")
		if getErr != nil {
			return state, fmt.Errorf("read existing commit marker: %w", getErr)
		}
		existingBytes, readErr := io.ReadAll(io.LimitReader(body, 1<<20))
		closeErr := body.Close()
		if readErr != nil || closeErr != nil {
			return state, errors.Join(readErr, closeErr)
		}
		if !bytes.Equal(existingBytes, marker) {
			return state, errors.New("existing commit marker does not match pending commit")
		}
		markerRef = existing
		err = nil
	}
	if err != nil {
		return state, fmt.Errorf("write commit marker: %w", err)
	}
	pending.Commit = markerRef
	state.CommittedGeneration = pending.ArchiveGeneration
	state.Committed = pending
	state.PendingCommit = nil
	state.Status = StatusCommitted
	state.CleanupStatus = CleanupPending
	state.UpdatedAt = s.now()
	if _, err := s.States.CompareAndSwap(ctx, state, etag); err != nil {
		return state, fmt.Errorf("publish committed generation: %w", err)
	}
	return state, nil
}

func (s *Service) cleanupSnapshots(ctx context.Context, state State) (State, error) {
	if len(state.SnapshotPaths) == 0 {
		return state, nil
	}
	cleanupErr := error(nil)
	remaining := make([]string, 0, len(state.SnapshotPaths))
	for _, snapshotPath := range state.SnapshotPaths {
		if err := s.Source.DeleteSnapshot(ctx, snapshotPath); err != nil {
			cleanupErr = errors.Join(cleanupErr, fmt.Errorf("delete VictoriaLogs snapshot: %w", err))
			remaining = append(remaining, snapshotPath)
		}
	}
	state.SnapshotPaths = remaining
	state.CleanupStatus = CleanupSucceeded
	if cleanupErr != nil {
		state.CleanupStatus = CleanupFailed
	}
	state.UpdatedAt = s.now()
	current, etag, err := s.States.Load(ctx, state.PartitionID)
	if err != nil {
		return state, errors.Join(cleanupErr, fmt.Errorf("load state after snapshot cleanup: %w", err))
	}
	current.CleanupStatus = state.CleanupStatus
	current.SnapshotPaths = state.SnapshotPaths
	current.UpdatedAt = s.now()
	if _, err := s.States.CompareAndSwap(ctx, current, etag); err != nil {
		return state, errors.Join(cleanupErr, fmt.Errorf("persist snapshot cleanup status: %w", err))
	}
	current.CleanupStatus = state.CleanupStatus
	current.SnapshotPaths = state.SnapshotPaths
	return current, cleanupErr
}

type localFile struct {
	path        string
	snapshotID  string
	key         string
	archivePath string
	size        int64
	remote      bool
}

func (s *Service) snapshotFiles(ctx context.Context, snapshotPath string) ([]localFile, error) {
	if source, ok := s.Source.(SnapshotFileSource); ok {
		files, err := source.ListSnapshotFiles(ctx, snapshotPath)
		if err != nil {
			return nil, fmt.Errorf("list snapshot files %s: %w", snapshotPath, err)
		}
		result := make([]localFile, 0, len(files))
		seen := make(map[string]struct{}, len(files))
		for _, file := range files {
			if err := validateSnapshotRelativePath(file.Path); err != nil {
				return nil, fmt.Errorf("invalid snapshot file path %q: %w", file.Path, err)
			}
			if file.Size < 0 {
				return nil, fmt.Errorf("snapshot file %q has negative size", file.Path)
			}
			if _, exists := seen[file.Path]; exists {
				return nil, fmt.Errorf("snapshot contains duplicate file path %q", file.Path)
			}
			seen[file.Path] = struct{}{}
			result = append(result, localFile{snapshotID: snapshotPath, key: file.Path, size: file.Size, remote: true})
		}
		sort.Slice(result, func(i, j int) bool { return result[i].key < result[j].key })
		return result, nil
	}
	root, err := filepath.Abs(s.Config.SnapshotRoot)
	if err != nil {
		return nil, err
	}
	resolvedRoot, err := filepath.EvalSymlinks(root)
	if err != nil {
		return nil, fmt.Errorf("resolve snapshot root: %w", err)
	}
	resolvedPath, err := filepath.EvalSymlinks(snapshotPath)
	if err != nil {
		return nil, fmt.Errorf("resolve snapshot path: %w", err)
	}
	if !within(resolvedRoot, resolvedPath) {
		return nil, errors.New("snapshot path escapes configured storage root")
	}
	var result []localFile
	err = filepath.WalkDir(resolvedPath, func(path string, entry os.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if entry.Type()&os.ModeSymlink != 0 {
			return fmt.Errorf("snapshot contains symlink: %s", entry.Name())
		}
		if entry.IsDir() {
			return nil
		}
		info, statErr := entry.Info()
		if statErr != nil {
			return statErr
		}
		if !info.Mode().IsRegular() {
			return fmt.Errorf("snapshot contains non-regular file: %s", entry.Name())
		}
		rel, relErr := filepath.Rel(resolvedPath, path)
		if relErr != nil {
			return relErr
		}
		result = append(result, localFile{path: path, key: filepath.ToSlash(rel), size: info.Size()})
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("walk snapshot: %w", err)
	}
	sort.Slice(result, func(i, j int) bool { return result[i].key < result[j].key })
	return result, nil
}

func validateSnapshotRelativePath(value string) error {
	if value == "" || strings.Contains(value, "\\") || filepath.IsAbs(value) || strings.HasPrefix(value, "/") {
		return errors.New("path must be a non-empty relative slash-separated path")
	}
	parts := strings.Split(value, "/")
	for i, part := range parts {
		if part == "" || part == "." || part == ".." {
			return errors.New("path contains an empty, dot, or parent segment")
		}
		if i == 0 && len(part) >= 2 && part[1] == ':' {
			return errors.New("path must not contain a volume prefix")
		}
	}
	return nil
}

func (s *Service) openSnapshotFile(ctx context.Context, file localFile) (io.ReadSeekCloser, error) {
	if file.remote {
		source := s.Source.(SnapshotFileSource)
		reader, err := source.OpenSnapshotFile(ctx, file.snapshotID, file.key)
		if err != nil {
			return nil, err
		}
		if reader == nil {
			return nil, errors.New("snapshot source returned a nil file reader")
		}
		return reader, nil
	}
	return os.Open(file.path)
}

func (s *Service) uploadFile(ctx context.Context, partitionDate, attemptID string, retainUntil time.Time, fileKey string, file localFile, state *State, etag *string) (ObjectRef, error) {
	input, err := s.openSnapshotFile(ctx, file)
	if err != nil {
		return ObjectRef{}, err
	}
	hash := sha256.New()
	resumable, supportsMultipart := s.Objects.(ResumableObjectStore)
	useMultipart := supportsMultipart && file.size >= s.multipartThreshold()
	multipartPartSize := s.uploadPartSize()
	if checkpoint, ok := state.Uploads[fileKey]; ok && checkpoint.PartSize > 0 {
		// Resume with the original part boundaries even if the configured size
		// changed after the checkpoint was created.
		multipartPartSize = checkpoint.PartSize
	}
	var partChecksums []string
	var hashed int64
	var copyErr error
	if useMultipart {
		if multipartPartSize <= 0 {
			copyErr = errors.New("multipart part size must be positive")
		} else {
			remaining := file.size
			for remaining > 0 {
				currentPartSize := min64(multipartPartSize, remaining)
				partHash := sha256.New()
				n, err := io.CopyN(io.MultiWriter(hash, partHash), localReadLimited(ctx, input), currentPartSize)
				hashed += n
				if err != nil {
					copyErr = err
					break
				}
				partChecksums = append(partChecksums, base64.StdEncoding.EncodeToString(partHash.Sum(nil)))
				remaining -= n
			}
			if copyErr == nil {
				var extra int64
				extra, copyErr = io.Copy(hash, localReadLimited(ctx, input))
				hashed += extra
			}
		}
	} else {
		hashed, copyErr = io.Copy(hash, localReadLimited(ctx, input))
	}
	if copyErr != nil {
		_ = input.Close()
		return ObjectRef{}, fmt.Errorf("hash snapshot file %s: %w", file.key, copyErr)
	}
	if err := input.Close(); err != nil {
		return ObjectRef{}, err
	}
	if hashed != file.size {
		return ObjectRef{}, fmt.Errorf("snapshot file %s size mismatch: read %d bytes, source reported %d", file.key, hashed, file.size)
	}
	digest := hex.EncodeToString(hash.Sum(nil))
	key := stateObjectPrefix(*state) + "data/" + fileKey
	if useMultipart {
		return s.uploadMultipart(ctx, resumable, key, fileKey, file, file.size, digest, multipartPartSize, partChecksums, retainUntil, state, etag)
	}
	input, err = s.openSnapshotFile(ctx, file)
	if err != nil {
		return ObjectRef{}, err
	}
	ref, putErr := s.Objects.PutImmutable(ctx, key, localReadLimited(ctx, input), file.size, digest, retainUntil)
	closeErr := input.Close()
	if errors.Is(putErr, ErrObjectAlreadyExists) {
		if recovered, recoverErr := s.recoverExistingObject(ctx, key, file.size, digest, retainUntil); recoverErr == nil {
			return recovered, nil
		}
	}
	if putErr != nil {
		return ObjectRef{}, fmt.Errorf("upload %s: %w", file.key, putErr)
	}
	if closeErr != nil {
		return ObjectRef{}, closeErr
	}
	ref.SHA256 = digest
	// PutObject already verifies the exact request body locally, and S3's
	// returned SHA-256 verifies the stored object. When S3 also returns the
	// immutable version ID, a second full-object GET adds no integrity check.
	if ref.VersionID != "" && ref.ChecksumSHA256 == base64.StdEncoding.EncodeToString(hash.Sum(nil)) {
		return ref, nil
	}
	body, actual, err := s.Objects.Get(ctx, ref.Key, ref.VersionID)
	if err != nil {
		return ObjectRef{}, fmt.Errorf("read uploaded object version %s: %w", ref.Key, err)
	}
	defer body.Close()
	remoteHash := sha256.New()
	if _, err := io.Copy(remoteHash, localReadLimited(ctx, body)); err != nil {
		return ObjectRef{}, fmt.Errorf("verify uploaded object %s: %w", ref.Key, err)
	}
	if hex.EncodeToString(remoteHash.Sum(nil)) != ref.SHA256 || actual.Size != ref.Size {
		return ObjectRef{}, fmt.Errorf("uploaded object verification failed: %s", ref.Key)
	}
	return ref, nil
}

func (s *Service) uploadMultipart(ctx context.Context, store ResumableObjectStore, key, checkpointKey string, file localFile, size int64, digest string, partSize int64, partChecksums []string, retainUntil time.Time, state *State, etag *string) (ObjectRef, error) {
	checkpoint, exists := state.Uploads[checkpointKey]
	if exists && (checkpoint.Size != size || checkpoint.SHA256 != digest || !checkpoint.RetainUntil.Equal(retainUntil)) {
		// The snapshot changed since the interrupted upload. Keep the incomplete
		// old MPU isolated and start a new immutable key under this attempt.
		delete(state.Uploads, checkpointKey)
		if _, err := s.persistState(ctx, state, etag); err != nil {
			return ObjectRef{}, fmt.Errorf("discard stale upload checkpoint: %w", err)
		}
		exists = false
	}
	if !exists {
		checkpoint = MultipartCheckpoint{
			Key: key, Size: size, PartSize: partSize,
			SHA256: digest, RetainUntil: retainUntil,
		}
		var err error
		checkpoint, err = store.BeginMultipart(ctx, checkpoint)
		if err != nil {
			return ObjectRef{}, fmt.Errorf("begin multipart upload %s: %w", key, err)
		}
		if state.Uploads == nil {
			state.Uploads = make(map[string]MultipartCheckpoint)
		}
		state.Uploads[checkpointKey] = checkpoint
		if _, err := s.persistState(ctx, state, etag); err != nil {
			return ObjectRef{}, fmt.Errorf("persist multipart upload ID: %w", err)
		}
	} else {
		listed, err := store.ListMultipartParts(ctx, checkpoint)
		if errors.Is(err, ErrMultipartUploadNotFound) {
			// A crash may happen after S3 completes the MPU but before the state
			// CAS removes its checkpoint. Accept only the exact expected object.
			body, ref, getErr := s.Objects.Get(ctx, checkpoint.Key, "")
			if getErr == nil {
				actualHash := sha256.New()
				actualSize, copyErr := io.Copy(actualHash, localReadLimited(ctx, body))
				closeErr := body.Close()
				if copyErr != nil || closeErr != nil {
					return ObjectRef{}, errors.Join(copyErr, closeErr)
				}
				if actualSize == size && hex.EncodeToString(actualHash.Sum(nil)) == digest {
					verifier, ok := s.Objects.(CompletedMultipartObjectVerifier)
					if !ok {
						return ObjectRef{}, errors.New("object store cannot verify completed multipart object retention")
					}
					if verifyErr := verifier.VerifyCompletedMultipartObject(ctx, ref, size, digest, checkpoint.RetainUntil); verifyErr != nil {
						return ObjectRef{}, fmt.Errorf("verify recovered multipart object retention: %w", verifyErr)
					}
					delete(state.Uploads, checkpointKey)
					if _, persistErr := s.persistState(ctx, state, etag); persistErr != nil {
						state.Uploads[checkpointKey] = checkpoint
						return ObjectRef{}, fmt.Errorf("persist completed multipart upload: %w", persistErr)
					}
					ref.Size = actualSize
					ref.SHA256 = digest
					return ref, nil
				}
				return ObjectRef{}, fmt.Errorf("completed multipart object does not match checkpoint: downloaded size %d (want %d), SHA-256 match=%t", actualSize, size, hex.EncodeToString(actualHash.Sum(nil)) == digest)
			}
			return ObjectRef{}, fmt.Errorf("multipart upload disappeared and completed object could not be read: %w", errors.Join(err, getErr))
		}
		if err != nil {
			return ObjectRef{}, fmt.Errorf("list multipart parts %s: %w", key, err)
		}
		checkpoint = listed
	}

	partCount := (size + checkpoint.PartSize - 1) / checkpoint.PartSize
	if partCount <= 0 || partCount > 10000 {
		return ObjectRef{}, fmt.Errorf("multipart upload has invalid part count %d", partCount)
	}
	if int64(len(partChecksums)) != partCount {
		return ObjectRef{}, fmt.Errorf("multipart source has %d part checksums, want %d", len(partChecksums), partCount)
	}
	completed := make(map[int32]MultipartPart, len(checkpoint.Parts))
	for _, part := range checkpoint.Parts {
		completed[part.Number] = part
	}
	for number := int32(1); number <= int32(partCount); number++ {
		offset := int64(number-1) * checkpoint.PartSize
		partSize := min64(checkpoint.PartSize, size-offset)
		wantChecksum := partChecksums[number-1]
		if part, ok := completed[number]; ok && part.Size == partSize && part.ETag != "" && part.ChecksumSHA256 == wantChecksum {
			continue
		}
		input, err := s.openSnapshotFile(ctx, file)
		if err != nil {
			return ObjectRef{}, fmt.Errorf("open snapshot file %s for multipart part %d: %w", file.key, number, err)
		}
		partBody, err := newSeekSectionReader(input, offset, partSize)
		if err != nil {
			_ = input.Close()
			return ObjectRef{}, fmt.Errorf("seek snapshot file %s for multipart part %d: %w", file.key, number, err)
		}
		part, uploadErr := store.UploadMultipartPart(ctx, checkpoint, number, localReadLimited(ctx, partBody), partSize)
		closeErr := input.Close()
		if uploadErr != nil || closeErr != nil {
			return ObjectRef{}, fmt.Errorf("upload multipart part %d for %s: %w", number, file.key, errors.Join(uploadErr, closeErr))
		}
		if part.ChecksumSHA256 != wantChecksum {
			return ObjectRef{}, fmt.Errorf("multipart part %d SHA-256 does not match source file %s", number, file.key)
		}
		completed[number] = part
		checkpoint.Parts = checkpoint.Parts[:0]
		for _, uploaded := range completed {
			checkpoint.Parts = append(checkpoint.Parts, uploaded)
		}
		sort.Slice(checkpoint.Parts, func(i, j int) bool { return checkpoint.Parts[i].Number < checkpoint.Parts[j].Number })
	}
	for number := int32(1); number <= int32(partCount); number++ {
		part, ok := completed[number]
		if !ok || part.ChecksumSHA256 != partChecksums[number-1] {
			return ObjectRef{}, fmt.Errorf("multipart part %d is missing or its SHA-256 does not match source file %s", number, file.key)
		}
	}

	ref, err := store.CompleteMultipart(ctx, checkpoint)
	if err != nil {
		if errors.Is(err, ErrObjectAlreadyExists) {
			if recovered, recoverErr := s.recoverExistingObject(ctx, checkpoint.Key, size, digest, retainUntil); recoverErr == nil {
				delete(state.Uploads, checkpointKey)
				if _, persistErr := s.persistState(ctx, state, etag); persistErr != nil {
					state.Uploads[checkpointKey] = checkpoint
					return ObjectRef{}, fmt.Errorf("persist completed multipart upload: %w", persistErr)
				}
				return recovered, nil
			}
		}
		return ObjectRef{}, fmt.Errorf("complete multipart upload %s: %w", checkpoint.Key, err)
	}
	if ref.Key != key || ref.Size != size || ref.SHA256 != digest {
		return ObjectRef{}, fmt.Errorf("completed multipart object key, size, or source SHA-256 does not match: %s", ref.Key)
	}
	delete(state.Uploads, checkpointKey)
	if _, err := s.persistState(ctx, state, etag); err != nil {
		state.Uploads[checkpointKey] = checkpoint
		return ObjectRef{}, fmt.Errorf("persist completed multipart upload: %w", err)
	}
	ref.SHA256 = digest
	return ref, nil
}

// seekSectionReader adapts an io.ReadSeekCloser to a bounded, seekable part
// reader. Each multipart part gets its own reopened source stream.
type seekSectionReader struct {
	reader io.ReadSeeker
	offset int64
	length int64
	pos    int64
}

func newSeekSectionReader(reader io.ReadSeeker, offset, length int64) (*seekSectionReader, error) {
	if offset < 0 || length < 0 {
		return nil, errors.New("invalid section bounds")
	}
	if _, err := reader.Seek(offset, io.SeekStart); err != nil {
		return nil, err
	}
	return &seekSectionReader{reader: reader, offset: offset, length: length}, nil
}

func (r *seekSectionReader) Read(p []byte) (int, error) {
	if r.pos >= r.length {
		return 0, io.EOF
	}
	if int64(len(p)) > r.length-r.pos {
		p = p[:r.length-r.pos]
	}
	n, err := r.reader.Read(p)
	r.pos += int64(n)
	return n, err
}

func (r *seekSectionReader) Seek(offset int64, whence int) (int64, error) {
	var next int64
	switch whence {
	case io.SeekStart:
		next = offset
	case io.SeekCurrent:
		next = r.pos + offset
	case io.SeekEnd:
		next = r.length + offset
	default:
		return 0, errors.New("invalid seek whence")
	}
	if next < 0 || next > r.length {
		return 0, errors.New("seek outside multipart section")
	}
	absolute, err := r.reader.Seek(r.offset+next, io.SeekStart)
	if err != nil {
		return 0, err
	}
	r.pos = next
	return absolute - r.offset, nil
}

func (s *Service) persistState(ctx context.Context, state *State, etag *string) (string, error) {
	state.UpdatedAt = s.now()
	next, err := s.States.CompareAndSwap(ctx, *state, *etag)
	if err != nil {
		return "", err
	}
	*etag = next
	return next, nil
}

func (s *Service) uploadPartSize() int64 {
	if s.Config.UploadPartSize > 0 {
		return s.Config.UploadPartSize
	}
	return 8 << 20
}

func (s *Service) multipartThreshold() int64 {
	if s.Config.MultipartThreshold > 0 {
		return s.Config.MultipartThreshold
	}
	return defaultMultipartThreshold
}

func (s *Service) putImmutable(ctx context.Context, key string, data []byte, retainUntil time.Time) (ObjectRef, error) {
	ref, err := s.Objects.PutImmutable(ctx, key, bytes.NewReader(data), int64(len(data)), sha256Hex(data), retainUntil)
	if err != nil {
		if errors.Is(err, ErrObjectAlreadyExists) {
			return s.recoverExistingObject(ctx, key, int64(len(data)), sha256Hex(data), retainUntil)
		}
		return ObjectRef{}, err
	}
	return ref, nil
}

// recoverExistingObject accepts an immutable object that was uploaded before a
// crash or state CAS failure. The object is reused only after reading its
// complete bytes and matching the expected SHA-256 and size. This keeps retry
// idempotence while rejecting a key collision with different content.
func (s *Service) recoverExistingObject(ctx context.Context, key string, size int64, digest string, retainUntil time.Time) (ObjectRef, error) {
	body, ref, err := s.Objects.Get(ctx, key, "")
	if err != nil {
		return ObjectRef{}, err
	}
	hash := sha256.New()
	actualSize, copyErr := io.Copy(hash, body)
	closeErr := body.Close()
	if copyErr != nil || closeErr != nil {
		return ObjectRef{}, errors.Join(copyErr, closeErr)
	}
	if actualSize != size || hex.EncodeToString(hash.Sum(nil)) != digest {
		return ObjectRef{}, fmt.Errorf("existing immutable object does not match expected size or SHA-256: key=%s size=%d want=%d", key, actualSize, size)
	}
	if objectLockRequired(s.Objects) {
		if ref.VersionID == "" {
			return ObjectRef{}, errors.New("existing immutable object has no version ID while Object Lock is enabled")
		}
		if ref.RetainUntil.Before(retainUntil) {
			return ObjectRef{}, errors.New("existing immutable object retention is earlier than requested")
		}
	}
	ref.Size = size
	ref.SHA256 = digest
	return ref, nil
}

var ErrObjectAlreadyExists = errors.New("immutable archive object already exists")

func (s *Service) loadOrCreate(ctx context.Context, partitionID, partitionDate, attemptID string, leaseToken int64, sourceInstance string) (State, string, string, error) {
	state, etag, err := s.States.Load(ctx, partitionID)
	keyID := encryptionKeyID(s.Config.EncryptionKey)
	if err == nil {
		if state.ActiveSourceInstance == sourceInstance && state.ActiveAttemptID != "" && state.EncryptionKeyID != keyID {
			return State{}, "", "", errors.New("encryption key or mode changed during archive attempt")
		}
		state.EncryptionKeyID = keyID
		// A process restart that resumes durable snapshot or multipart progress is
		// the same logical archive attempt. The fencing token distinguishes the
		// new lease holder from the process that previously owned this attempt.
		sourceChanged := state.ActiveSourceInstance != sourceInstance
		if sourceChanged && state.Status != StatusCommitted && state.PendingCommit == nil &&
			(state.ActiveAttemptID != "" || len(state.SnapshotPaths) > 0 || len(state.Uploads) > 0 || len(state.AttemptObjects) > 0) {
			state.SupersededAttempts = append(state.SupersededAttempts, SupersededAttempt{
				AttemptID: state.ActiveAttemptID, SourceInstance: state.ActiveSourceInstance,
				SnapshotPaths:            append([]string(nil), state.SnapshotPaths...),
				Uploads:                  cloneUploadCheckpoints(state.Uploads),
				Objects:                  append([]ObjectRef(nil), state.AttemptObjects...),
				MultipartCleanupComplete: len(state.Uploads) == 0,
			})
			state.SnapshotPaths = nil
			state.Uploads = nil
			state.AttemptObjects = nil
		}
		if !sourceChanged && state.Status != StatusCommitted && state.PendingCommit == nil && state.ActiveAttemptID != "" {
			attemptID = state.ActiveAttemptID
		}
		if state.Status == StatusCommitted && state.PendingCommit == nil {
			state.SnapshotPaths = nil
			state.Uploads = nil
			state.AttemptObjects = nil
		}
		if state.ActiveAttemptID != attemptID {
			state.ObjectPrefix = objectPrefix(s.Config.Region, s.Config.ClusterName, s.Config.StorageID, partitionDate, attemptID)
		}
		state.ActiveAttemptID = attemptID
		state.ActiveSourceInstance = sourceInstance
		state.FencingToken++
		if leaseToken > state.FencingToken {
			state.FencingToken = leaseToken
		}
		state.Status = StatusLocked
		state.UpdatedAt = s.now()
		newETag, swapErr := s.States.CompareAndSwap(ctx, state, etag)
		return state, newETag, attemptID, swapErr
	}
	if !errors.Is(err, ErrNotFound) {
		return State{}, "", "", err
	}
	state = State{
		SchemaVersion: 1, EncryptionKeyID: keyID, PartitionID: partitionID, Region: s.Config.Region,
		ClusterName: s.Config.ClusterName, StorageID: s.Config.StorageID,
		PartitionDate: partitionDate, ObjectPrefix: objectPrefix(s.Config.Region, s.Config.ClusterName, s.Config.StorageID, partitionDate, attemptID),
		Status: StatusLocked, ActiveSourceInstance: sourceInstance,
		ActiveAttemptID: attemptID, FencingToken: max64(1, leaseToken),
		UpdatedAt: s.now(),
	}
	etag, err = s.States.Create(ctx, state)
	if err != nil {
		return State{}, "", "", err
	}
	return state, etag, attemptID, nil
}

func (s *Service) cleanupSupersededUploads(ctx context.Context, state *State, etag *string) error {
	for i := range state.SupersededAttempts {
		attempt := &state.SupersededAttempts[i]
		if attempt.MultipartCleanupComplete {
			continue
		}
		aborter, ok := s.Objects.(MultipartAborter)
		if !ok {
			return errors.New("object store cannot abort superseded multipart uploads")
		}
		for _, checkpoint := range attempt.Uploads {
			if err := aborter.AbortMultipart(ctx, checkpoint); err != nil {
				if errors.Is(err, ErrMultipartUploadNotFound) {
					continue
				}
				return fmt.Errorf("abort superseded multipart upload %q: %w", checkpoint.UploadID, err)
			}
		}
		attempt.MultipartCleanupComplete = true
		if _, err := s.persistState(ctx, state, etag); err != nil {
			attempt.MultipartCleanupComplete = false
			return fmt.Errorf("persist superseded multipart cleanup: %w", err)
		}
	}
	return nil
}

func cloneUploadCheckpoints(checkpoints map[string]MultipartCheckpoint) map[string]MultipartCheckpoint {
	if len(checkpoints) == 0 {
		return nil
	}
	cloned := make(map[string]MultipartCheckpoint, len(checkpoints))
	for key, checkpoint := range checkpoints {
		checkpoint.Parts = append([]MultipartPart(nil), checkpoint.Parts...)
		cloned[key] = checkpoint
	}
	return cloned
}

func appendObjectRef(refs []ObjectRef, candidate ObjectRef) []ObjectRef {
	for _, ref := range refs {
		if ref.Key == candidate.Key && ref.VersionID == candidate.VersionID {
			return refs
		}
	}
	return append(refs, candidate)
}

func (s *Service) fail(ctx context.Context, state State, etag string, cause error) (State, error) {
	state.Status = StatusFailed
	state.UpdatedAt = s.now()
	if _, err := s.States.CompareAndSwap(ctx, state, etag); err != nil {
		return state, errors.Join(cause, fmt.Errorf("persist failure state: %w", err))
	}
	return state, cause
}

func (s *Service) needsReconciliation(ctx context.Context, state State, etag string, cause error) (State, error) {
	state.Status = StatusNeedsReconciliation
	state.UpdatedAt = s.now()
	if _, err := s.States.CompareAndSwap(ctx, state, etag); err != nil {
		return state, errors.Join(ErrNeedsReconciliation, cause, fmt.Errorf("persist reconciliation state: %w", err))
	}
	return state, errors.Join(ErrNeedsReconciliation, cause)
}

func (s *Service) validate(date string) error {
	if len(s.Config.EncryptionKey) != 0 && len(s.Config.EncryptionKey) != 32 {
		return errors.New("archive encryption key must be 32 bytes")
	}
	if s.Config.Region == "" || s.Config.SourceInstance == "" || (s.Config.ClusterName == "") != (s.Config.StorageID == "") {
		return errors.New("region and source instance are required")
	}
	if s.Source == nil || s.Objects == nil || s.States == nil || s.Leases == nil {
		return errors.New("snapshot source, object store, state store and lease manager are required")
	}
	if s.Config.SnapshotRoot == "" {
		if _, ok := s.Source.(SnapshotFileSource); !ok {
			return errors.New("snapshot root is required for local snapshot sources")
		}
	}
	if s.Config.RetentionDays < 1 {
		return errors.New("retention must be at least one day")
	}
	if s.Config.UploadPartSize != 0 && (s.Config.UploadPartSize < minS3UploadPartSize || s.Config.UploadPartSize > maxS3UploadPartSize) {
		return fmt.Errorf("multipart part size must be between %d and %d bytes", minS3UploadPartSize, maxS3UploadPartSize)
	}
	if s.Config.MultipartThreshold != 0 && (s.Config.MultipartThreshold < minS3UploadPartSize || s.Config.MultipartThreshold > maxS3UploadPartSize) {
		return fmt.Errorf("multipart threshold must be between %d and %d bytes", minS3UploadPartSize, maxS3UploadPartSize)
	}
	if s.Config.LocalReadBytesPerSecond < 0 {
		return errors.New("local read rate must be zero (unlimited) or positive")
	}
	parsed, err := time.Parse("20060102", date)
	if err != nil || parsed.Format("20060102") != date {
		return errors.New("partition date must be a valid UTC YYYYMMDD date")
	}
	return nil
}

func (s *Service) now() time.Time {
	if s.Config.Clock != nil {
		return s.Config.Clock().UTC()
	}
	return time.Now().UTC()
}

func partitionEnd(date string) time.Time {
	parsed, _ := time.Parse("20060102", date)
	return parsed.UTC().Add(24 * time.Hour)
}

func partitionIdentity(region, clusterName, storageID, date string) string {
	if clusterName == "" && storageID == "" {
		return region + "/" + date
	}
	return region + "/cluster=" + url.PathEscape(clusterName) + "/storage=" + url.PathEscape(storageID) + "/" + date
}

func objectPrefix(region, clusterName, storageID, date, attemptID string) string {
	prefix := "region=" + url.PathEscape(region) + "/"
	if clusterName != "" && storageID != "" {
		prefix += "cluster=" + url.PathEscape(clusterName) + "/storage=" + url.PathEscape(storageID) + "/"
	}
	return prefix + "partition=" + date + "/attempt=" + attemptID + "/"
}

func legacyObjectPrefix(date, attemptID string) string {
	return "partition=" + date + "/attempt=" + attemptID + "/"
}

func stateObjectPrefix(state State) string {
	if state.ObjectPrefix != "" {
		return state.ObjectPrefix
	}
	attemptID := state.ActiveAttemptID
	if attemptID == "" && state.PendingCommit != nil {
		attemptID = state.PendingCommit.AttemptID
	}
	if attemptID == "" && state.Committed != nil {
		attemptID = state.Committed.AttemptID
	}
	return legacyObjectPrefix(state.PartitionDate, attemptID)
}

func within(root, path string) bool {
	rel, err := filepath.Rel(root, path)
	return err == nil && rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator)) && !filepath.IsAbs(rel)
}

func randomID() (string, error) {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", err
	}
	return hex.EncodeToString(b[:]), nil
}

func sha256Hex(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

func max64(a, b int64) int64 {
	if a > b {
		return a
	}
	return b
}

func min64(a, b int64) int64 {
	if a < b {
		return a
	}
	return b
}
