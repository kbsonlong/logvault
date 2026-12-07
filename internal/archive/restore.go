package archive

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"strings"
	"time"
)

const maxArchiveMetadataBytes = 16 << 20

type commitMarker struct {
	SchemaVersion  int       `json:"schema_version"`
	PartitionID    string    `json:"partition_id"`
	Region         string    `json:"region"`
	Partition      string    `json:"partition"`
	AttemptID      string    `json:"attempt_id"`
	Generation     int64     `json:"archive_generation"`
	FencingToken   int64     `json:"fencing_token"`
	Manifest       ObjectRef `json:"manifest"`
	ManifestSHA256 string    `json:"manifest_sha256"`
}

// DownloadCommittedArchive verifies the authoritative commit, manifest, and
// exact data object versions, then writes the verified snapshot into a new
// destination directory. It does not modify VictoriaLogs storage.
func DownloadCommittedArchive(ctx context.Context, states StateStore, objects ObjectStore, partitionID, destination string, keys ...[]byte) (Manifest, error) {
	if states == nil || objects == nil {
		return Manifest{}, errors.New("archive state and object stores are required")
	}
	if strings.TrimSpace(partitionID) == "" {
		return Manifest{}, errors.New("partition ID is required")
	}
	if strings.TrimSpace(destination) == "" {
		return Manifest{}, errors.New("restore destination is required")
	}
	state, _, err := states.Load(ctx, partitionID)
	if err != nil {
		return Manifest{}, fmt.Errorf("load committed archive state: %w", err)
	}
	if state.PartitionID != partitionID || state.Region == "" || state.PartitionDate == "" {
		return Manifest{}, errors.New("archive state identity is incomplete or does not match the requested partition")
	}
	if _, err := time.Parse("20060102", state.PartitionDate); err != nil || state.PartitionID != partitionIdentity(state.Region, state.ClusterName, state.StorageID, state.PartitionDate) {
		return Manifest{}, errors.New("archive state has an invalid region or UTC partition date")
	}
	if state.Committed == nil || state.CommittedGeneration < 1 || state.Committed.ArchiveGeneration != state.CommittedGeneration {
		return Manifest{}, errors.New("partition has no authoritative committed archive generation")
	}
	if objectLockRequired(objects) && (state.Committed.Commit.VersionID == "" || state.Committed.Manifest.VersionID == "") {
		return Manifest{}, errors.New("committed archive is missing exact object version references")
	}

	markerBytes, markerRef, err := readExactObject(ctx, objects, state.Committed.Commit, maxArchiveMetadataBytes)
	if err != nil {
		return Manifest{}, fmt.Errorf("read exact commit marker: %w", err)
	}
	if objectLockRequired(objects) {
		if err := requireRetention(markerRef.RetainUntil, state.Committed.Commit.RetainUntil, "commit marker"); err != nil {
			return Manifest{}, err
		}
	}
	var marker commitMarker
	if err := json.Unmarshal(markerBytes, &marker); err != nil {
		return Manifest{}, fmt.Errorf("decode commit marker: %w", err)
	}
	if marker.SchemaVersion != 1 || marker.PartitionID != state.PartitionID || marker.Region != state.Region ||
		marker.Partition != state.PartitionDate || marker.AttemptID != state.Committed.AttemptID ||
		marker.Generation != state.CommittedGeneration || marker.FencingToken != state.Committed.FencingToken ||
		!sameObjectVersion(marker.Manifest, state.Committed.Manifest) || marker.ManifestSHA256 != state.Committed.ManifestSHA256 {
		return Manifest{}, errors.New("commit marker does not match authoritative state")
	}

	manifestBytes, manifestRef, err := readExactObject(ctx, objects, state.Committed.Manifest, maxArchiveMetadataBytes)
	if err != nil {
		return Manifest{}, fmt.Errorf("read exact manifest version: %w", err)
	}
	if objectLockRequired(objects) {
		if err := requireRetention(manifestRef.RetainUntil, state.Committed.Manifest.RetainUntil, "manifest"); err != nil {
			return Manifest{}, err
		}
	}
	if sha256Hex(manifestBytes) != state.Committed.ManifestSHA256 {
		return Manifest{}, errors.New("manifest SHA-256 does not match commit decision")
	}
	var manifest Manifest
	if err := json.Unmarshal(manifestBytes, &manifest); err != nil {
		return Manifest{}, fmt.Errorf("decode manifest: %w", err)
	}
	if manifest.SchemaVersion == 3 {
		if err := loadManifestFileIndexes(ctx, objects, &manifest, stateObjectPrefix(state)); err != nil {
			return Manifest{}, err
		}
	}
	if !manifest.Verified || (manifest.SchemaVersion < 1 || manifest.SchemaVersion > 3) || manifest.PartitionID != state.PartitionID ||
		manifest.Region != state.Region || manifest.ClusterName != state.ClusterName || manifest.StorageID != state.StorageID || manifest.Partition != state.PartitionDate ||
		manifest.AttemptID != state.Committed.AttemptID || manifest.ArchiveGeneration != state.CommittedGeneration ||
		manifest.SourceInstance != state.Committed.SourceInstance || manifest.FencingToken != state.Committed.FencingToken ||
		!manifest.RetainUntil.Equal(state.Committed.Manifest.RetainUntil) || manifest.FileCount != len(manifest.Files) || len(manifest.Files) == 0 {
		return Manifest{}, errors.New("manifest identity, generation, or file count does not match committed state")
	}

	var key []byte
	if len(keys) > 0 {
		key = keys[0]
	}
	if manifest.Encryption != "" && manifest.Encryption != encryptionFormat {
		return Manifest{}, errors.New("unsupported archive encryption format")
	}
	if manifest.Encryption != "" && len(key) != 32 {
		return Manifest{}, errors.New("encrypted archive requires a 32-byte local key")
	}

	destination, err = filepath.Abs(destination)
	if err != nil {
		return Manifest{}, fmt.Errorf("resolve restore destination: %w", err)
	}
	parent := filepath.Dir(destination)
	if err := os.MkdirAll(parent, 0o700); err != nil {
		return Manifest{}, fmt.Errorf("create restore parent directory: %w", err)
	}
	if _, err := os.Lstat(destination); err == nil {
		return Manifest{}, errors.New("restore destination already exists")
	} else if !errors.Is(err, os.ErrNotExist) {
		return Manifest{}, fmt.Errorf("inspect restore destination: %w", err)
	}
	stage, err := os.MkdirTemp(parent, ".logvault-restore-*")
	if err != nil {
		return Manifest{}, fmt.Errorf("create restore staging directory: %w", err)
	}
	published := false
	defer func() {
		if !published {
			_ = os.RemoveAll(stage)
		}
	}()

	prefix := stateObjectPrefix(state) + "data/"
	if manifest.SchemaVersion == 2 || (manifest.SchemaVersion == 3 && manifest.FileLayoutVersion == 2) {
		if err := restoreManifestV2(ctx, objects, manifest, stage, prefix); err != nil {
			return Manifest{}, err
		}
		if manifest.Encryption != "" {
			if err := decryptStage(ctx, stage, stateObjectPrefix(state), manifest, key); err != nil {
				return Manifest{}, err
			}
		}
		if err := os.Rename(stage, destination); err != nil {
			return Manifest{}, fmt.Errorf("publish verified restore directory: %w", err)
		}
		published = true
		return manifest, nil
	}
	seen := make(map[string]struct{}, len(manifest.Files))
	for _, entry := range manifest.Files {
		relative, err := restoreRelativePath(entry.Key, prefix)
		if err != nil {
			return Manifest{}, err
		}
		if _, exists := seen[relative]; exists {
			return Manifest{}, fmt.Errorf("manifest contains duplicate restore path %q", relative)
		}
		seen[relative] = struct{}{}
		if (objectLockRequired(objects) && entry.VersionID == "") || entry.Size < 0 || !isSHA256(entry.SHA256) {
			return Manifest{}, fmt.Errorf("manifest has invalid object reference for %q", entry.Key)
		}
		if entry.RetainUntil.Before(manifest.RetainUntil) {
			return Manifest{}, fmt.Errorf("manifest retention for %q is shorter than the archive retention policy", entry.Key)
		}

		body, actual, err := objects.Get(ctx, entry.Key, entry.VersionID)
		if err != nil {
			return Manifest{}, fmt.Errorf("read data object %q version %q: %w", entry.Key, entry.VersionID, err)
		}
		if actual.Key != entry.Key || actual.VersionID != entry.VersionID || actual.Size != entry.Size {
			_ = body.Close()
			return Manifest{}, fmt.Errorf("data object metadata does not match manifest for %q", entry.Key)
		}
		if objectLockRequired(objects) {
			if err := requireRetention(actual.RetainUntil, entry.RetainUntil, "data object "+entry.Key); err != nil {
				_ = body.Close()
				return Manifest{}, err
			}
		}

		path := filepath.Join(stage, filepath.FromSlash(relative))
		if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
			_ = body.Close()
			return Manifest{}, fmt.Errorf("create restore path for %q: %w", entry.Key, err)
		}
		file, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
		if err != nil {
			_ = body.Close()
			return Manifest{}, fmt.Errorf("create restored file for %q: %w", entry.Key, err)
		}
		hash := sha256.New()
		written, copyErr := io.Copy(io.MultiWriter(file, hash), body)
		bodyErr := body.Close()
		fileErr := file.Close()
		if copyErr != nil || bodyErr != nil || fileErr != nil {
			return Manifest{}, errors.Join(copyErr, bodyErr, fileErr)
		}
		if written != entry.Size || hex.EncodeToString(hash.Sum(nil)) != entry.SHA256 {
			return Manifest{}, fmt.Errorf("downloaded object failed size or SHA-256 verification: %q", entry.Key)
		}
	}

	if manifest.Encryption != "" {
		if err := decryptStage(ctx, stage, stateObjectPrefix(state), manifest, key); err != nil {
			return Manifest{}, err
		}
	}
	if err := os.Rename(stage, destination); err != nil {
		return Manifest{}, fmt.Errorf("publish verified restore directory: %w", err)
	}
	published = true
	return manifest, nil
}

// RestoreCommittedDateRange downloads and verifies every committed partition in
// the inclusive date range, then publishes the complete partitions directory
// into an otherwise empty VictoriaLogs storage path. The VictoriaLogs process
// must not be running against storageDataPath during this operation.
func RestoreCommittedDateRange(ctx context.Context, states StateStore, objects ObjectStore, region, clusterName, storageID, fromDate, toDate, storageDataPath string, keys ...[]byte) ([]Manifest, error) {
	if states == nil || objects == nil {
		return nil, errors.New("archive state and object stores are required")
	}
	region = strings.TrimSpace(region)
	clusterName = strings.TrimSpace(clusterName)
	storageID = strings.TrimSpace(storageID)
	if region == "" {
		return nil, errors.New("archive region is required")
	}
	if (clusterName == "") != (storageID == "") {
		return nil, errors.New("cluster name and storage ID must be configured together")
	}
	from, err := time.Parse("20060102", strings.TrimSpace(fromDate))
	if err != nil || from.Format("20060102") != strings.TrimSpace(fromDate) {
		return nil, errors.New("from date is invalid; expected an eight-digit date")
	}
	to, err := time.Parse("20060102", strings.TrimSpace(toDate))
	if err != nil || to.Format("20060102") != strings.TrimSpace(toDate) {
		return nil, errors.New("to date is invalid; expected an eight-digit date")
	}
	if to.Before(from) {
		return nil, errors.New("to date must be on or after from date")
	}
	if strings.TrimSpace(storageDataPath) == "" {
		return nil, errors.New("VictoriaLogs storage data path is required")
	}

	var dates []time.Time
	for date := from; !date.After(to); date = date.AddDate(0, 0, 1) {
		dates = append(dates, date)
		if len(dates) > 3660 {
			return nil, errors.New("restore range cannot exceed 3660 days")
		}
	}

	storageRoot, err := filepath.Abs(storageDataPath)
	if err != nil {
		return nil, fmt.Errorf("resolve VictoriaLogs storage path: %w", err)
	}
	if err := os.MkdirAll(storageRoot, 0o750); err != nil {
		return nil, fmt.Errorf("create VictoriaLogs storage path: %w", err)
	}
	partitionsPath := filepath.Join(storageRoot, "partitions")
	if info, err := os.Lstat(partitionsPath); err == nil {
		if !info.IsDir() {
			return nil, errors.New("VictoriaLogs partitions path exists and is not a directory")
		}
		entries, err := os.ReadDir(partitionsPath)
		if err != nil {
			return nil, fmt.Errorf("inspect VictoriaLogs partitions path: %w", err)
		}
		if len(entries) != 0 {
			return nil, errors.New("VictoriaLogs partitions path must be empty; refusing to overwrite existing data")
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return nil, fmt.Errorf("inspect VictoriaLogs partitions path: %w", err)
	}

	stageRoot, err := os.MkdirTemp(storageRoot, ".logvault-restore-*")
	if err != nil {
		return nil, fmt.Errorf("create restore staging directory: %w", err)
	}
	defer os.RemoveAll(stageRoot)
	downloadsPath := filepath.Join(stageRoot, "downloads")
	stagedPartitionsPath := filepath.Join(stageRoot, "partitions")
	if err := os.MkdirAll(stagedPartitionsPath, 0o700); err != nil {
		return nil, fmt.Errorf("create staged partitions directory: %w", err)
	}

	manifests := make([]Manifest, 0, len(dates))
	for _, date := range dates {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		dateText := date.Format("20060102")
		partitionID := partitionIdentity(region, clusterName, storageID, dateText)
		destination := filepath.Join(downloadsPath, dateText)
		manifest, err := DownloadCommittedArchive(ctx, states, objects, partitionID, destination, keys...)
		if err != nil {
			return nil, fmt.Errorf("restore partition %s: %w", partitionID, err)
		}
		snapshotPath := filepath.Join(destination, "snapshot-0000")
		if info, err := os.Stat(snapshotPath); err != nil {
			return nil, fmt.Errorf("partition %s has no snapshot-0000 directory: %w", partitionID, err)
		} else if !info.IsDir() {
			return nil, fmt.Errorf("partition %s snapshot-0000 is not a directory", partitionID)
		}
		stagedPartitionPath := filepath.Join(stagedPartitionsPath, dateText)
		if err := os.Rename(snapshotPath, stagedPartitionPath); err != nil {
			return nil, fmt.Errorf("stage VictoriaLogs partition %s: %w", partitionID, err)
		}
		manifests = append(manifests, manifest)
	}

	if info, err := os.Lstat(partitionsPath); err == nil {
		if !info.IsDir() {
			return nil, errors.New("VictoriaLogs partitions path changed and is not a directory")
		}
		entries, err := os.ReadDir(partitionsPath)
		if err != nil {
			return nil, fmt.Errorf("recheck VictoriaLogs partitions path: %w", err)
		}
		if len(entries) != 0 {
			return nil, errors.New("VictoriaLogs partitions path changed during restore; refusing to overwrite existing data")
		}
		if err := os.Remove(partitionsPath); err != nil {
			return nil, fmt.Errorf("remove empty VictoriaLogs partitions directory: %w", err)
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return nil, fmt.Errorf("recheck VictoriaLogs partitions path: %w", err)
	}
	if err := os.Rename(stagedPartitionsPath, partitionsPath); err != nil {
		return nil, fmt.Errorf("publish restored VictoriaLogs partitions: %w", err)
	}
	return manifests, nil
}

func loadManifestFileIndexes(ctx context.Context, objects ObjectStore, manifest *Manifest, attemptPrefix string) error {
	if len(manifest.Files) != 0 || len(manifest.FileIndexes) == 0 || (manifest.FileLayoutVersion != 1 && manifest.FileLayoutVersion != 2) {
		return errors.New("schema v3 manifest must reference file indexes and declare a valid file layout")
	}
	seenKeys := make(map[string]struct{}, len(manifest.FileIndexes))
	var total int
	for _, index := range manifest.FileIndexes {
		if !strings.HasPrefix(index.Key, attemptPrefix+"indexes/") || index.Size < 0 || index.Size > maxArchiveMetadataBytes || index.FileCount < 1 || !isSHA256(index.SHA256) {
			return errors.New("manifest contains an invalid file index reference")
		}
		if _, exists := seenKeys[index.Key]; exists {
			return fmt.Errorf("manifest contains duplicate file index key %q", index.Key)
		}
		seenKeys[index.Key] = struct{}{}
		if objectLockRequired(objects) && index.VersionID == "" {
			return fmt.Errorf("file index %q has no exact object version", index.Key)
		}
		body, actual, err := objects.Get(ctx, index.Key, index.VersionID)
		if err != nil {
			return fmt.Errorf("read file index %q: %w", index.Key, err)
		}
		if actual.Key != index.Key || actual.VersionID != index.VersionID || actual.Size != index.Size {
			_ = body.Close()
			return fmt.Errorf("file index metadata mismatch for %q", index.Key)
		}
		if objectLockRequired(objects) {
			if err := requireRetention(actual.RetainUntil, index.RetainUntil, "file index "+index.Key); err != nil {
				_ = body.Close()
				return err
			}
		}
		data, err := io.ReadAll(io.LimitReader(body, index.Size+1))
		closeErr := body.Close()
		if err != nil || closeErr != nil || int64(len(data)) != index.Size || sha256Hex(data) != index.SHA256 {
			return fmt.Errorf("file index failed size or SHA-256 verification: %q", index.Key)
		}
		var decoded struct {
			SchemaVersion int         `json:"schema_version"`
			Files         []FileEntry `json:"files"`
		}
		if err := json.Unmarshal(data, &decoded); err != nil || decoded.SchemaVersion != 1 || len(decoded.Files) != index.FileCount {
			return fmt.Errorf("file index has invalid schema or file count: %q", index.Key)
		}
		manifest.Files = append(manifest.Files, decoded.Files...)
		total += len(decoded.Files)
	}
	if total != manifest.FileCount {
		return fmt.Errorf("manifest file indexes contain %d entries, want %d", total, manifest.FileCount)
	}
	return nil
}

func restoreManifestV2(ctx context.Context, objects ObjectStore, manifest Manifest, stage, prefix string) error {
	packs := make(map[string]PackEntry, len(manifest.Packs))
	for _, pack := range manifest.Packs {
		if pack.ID == "" || pack.Key == "" || pack.Size < 0 || !isSHA256(pack.SHA256) {
			return errors.New("manifest contains an invalid pack reference")
		}
		if _, exists := packs[pack.ID]; exists {
			return fmt.Errorf("manifest contains duplicate pack ID %q", pack.ID)
		}
		packs[pack.ID] = pack
	}
	seen := make(map[string]struct{}, len(manifest.Files))
	packFiles := make(map[string][]FileEntry, len(packs))
	for _, entry := range manifest.Files {
		if entry.Path == "" || entry.Size < 0 || !isSHA256(entry.SHA256) {
			return errors.New("manifest contains an invalid v2 file entry")
		}
		path, err := restoreRelativePath(prefix+entry.Path, prefix)
		if err != nil {
			return err
		}
		if _, exists := seen[path]; exists {
			return fmt.Errorf("manifest contains duplicate restore path %q", path)
		}
		seen[path] = struct{}{}
		switch entry.Storage {
		case "raw":
			if entry.Key == "" || entry.PackID != "" || entry.Length != 0 || entry.Offset != 0 || (objectLockRequired(objects) && entry.VersionID == "") {
				return fmt.Errorf("raw manifest entry %q has invalid object reference", path)
			}
			body, actual, err := objects.Get(ctx, entry.Key, entry.VersionID)
			if err != nil {
				return fmt.Errorf("read raw object %q: %w", entry.Key, err)
			}
			if actual.Key != entry.Key || actual.VersionID != entry.VersionID || actual.Size != entry.Size {
				_ = body.Close()
				return fmt.Errorf("raw object metadata mismatch for %q", path)
			}
			if objectLockRequired(objects) {
				if err := requireRetention(actual.RetainUntil, entry.RetainUntil, "raw object "+entry.Key); err != nil {
					_ = body.Close()
					return err
				}
			}
			if err := writeRestoredFile(stage, path, body, entry.Size, entry.SHA256); err != nil {
				_ = body.Close()
				return err
			}
			if err := body.Close(); err != nil {
				return err
			}
		case "pack":
			pack, exists := packs[entry.PackID]
			if !exists || entry.Key != "" || entry.Offset < 0 || entry.Length != entry.Size || entry.Offset > pack.Size || entry.Length > pack.Size-entry.Offset || entry.Offset > math.MaxInt64-entry.Length {
				return fmt.Errorf("packed file %q has invalid pack reference or byte range", path)
			}
			packFiles[entry.PackID] = append(packFiles[entry.PackID], entry)
		default:
			return fmt.Errorf("file %q has unsupported storage type %q", path, entry.Storage)
		}
	}
	for id, pack := range packs {
		entries := packFiles[id]
		if len(entries) == 0 {
			return fmt.Errorf("manifest contains unreferenced pack %q", id)
		}
		if objectLockRequired(objects) && pack.VersionID == "" {
			return fmt.Errorf("pack %q has no exact object version", id)
		}
		body, actual, err := objects.Get(ctx, pack.Key, pack.VersionID)
		if err != nil {
			return fmt.Errorf("read pack %q: %w", id, err)
		}
		if actual.Key != pack.Key || actual.VersionID != pack.VersionID || actual.Size != pack.Size {
			_ = body.Close()
			return fmt.Errorf("pack metadata mismatch for %q", id)
		}
		if objectLockRequired(objects) {
			if err := requireRetention(actual.RetainUntil, pack.RetainUntil, "pack "+id); err != nil {
				_ = body.Close()
				return err
			}
		}
		tmp, err := os.CreateTemp("", "logvault-restore-pack-*")
		if err != nil {
			_ = body.Close()
			return fmt.Errorf("create temporary pack file: %w", err)
		}
		hash := sha256.New()
		written, copyErr := io.Copy(io.MultiWriter(tmp, hash), io.LimitReader(body, pack.Size+1))
		bodyErr := body.Close()
		if copyErr != nil || bodyErr != nil {
			_ = tmp.Close()
			_ = os.Remove(tmp.Name())
			return errors.Join(copyErr, bodyErr)
		}
		if written != pack.Size || hex.EncodeToString(hash.Sum(nil)) != pack.SHA256 {
			_ = tmp.Close()
			_ = os.Remove(tmp.Name())
			return fmt.Errorf("pack failed size or SHA-256 verification: %q", id)
		}
		for _, entry := range entries {
			section := io.NewSectionReader(tmp, entry.Offset, entry.Length)
			if err := writeRestoredFile(stage, entry.Path, section, entry.Size, entry.SHA256); err != nil {
				_ = tmp.Close()
				_ = os.Remove(tmp.Name())
				return err
			}
		}
		closeErr := tmp.Close()
		removeErr := os.Remove(tmp.Name())
		if closeErr != nil || removeErr != nil {
			return errors.Join(closeErr, removeErr)
		}
	}
	return nil
}

func writeRestoredFile(stage, relative string, content io.Reader, size int64, expectedSHA256 string) error {
	path := filepath.Join(stage, filepath.FromSlash(relative))
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return fmt.Errorf("create restore path for %q: %w", relative, err)
	}
	file, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		return fmt.Errorf("create restored file for %q: %w", relative, err)
	}
	hash := sha256.New()
	written, copyErr := io.Copy(io.MultiWriter(file, hash), content)
	closeErr := file.Close()
	if copyErr != nil || closeErr != nil {
		return errors.Join(copyErr, closeErr)
	}
	if written != size || hex.EncodeToString(hash.Sum(nil)) != expectedSHA256 {
		return fmt.Errorf("restored file failed size or SHA-256 verification: %q", relative)
	}
	return nil
}

func readExactObject(ctx context.Context, objects ObjectStore, expected ObjectRef, maxBytes int64) ([]byte, ObjectRef, error) {
	body, actual, err := objects.Get(ctx, expected.Key, expected.VersionID)
	if err != nil {
		return nil, ObjectRef{}, err
	}
	defer body.Close()
	if actual.Bucket != expected.Bucket || actual.Key != expected.Key || actual.VersionID != expected.VersionID || actual.Size < 0 || actual.Size > maxBytes {
		return nil, ObjectRef{}, errors.New("object metadata does not match expected version or size limit")
	}
	if actual.Size != expected.Size {
		return nil, ObjectRef{}, errors.New("object size does not match committed reference")
	}
	content, err := io.ReadAll(io.LimitReader(body, maxBytes+1))
	if err != nil {
		return nil, ObjectRef{}, err
	}
	if int64(len(content)) > maxBytes || int64(len(content)) != actual.Size {
		return nil, ObjectRef{}, errors.New("object body size exceeds metadata or safety limit")
	}
	if expected.SHA256 != "" && sha256Hex(content) != expected.SHA256 {
		return nil, ObjectRef{}, errors.New("object body SHA-256 does not match committed reference")
	}
	return content, actual, nil
}

func restoreRelativePath(key, prefix string) (string, error) {
	if !strings.HasPrefix(key, prefix) {
		return "", fmt.Errorf("manifest object key %q is outside the committed attempt prefix", key)
	}
	relative := strings.TrimPrefix(key, prefix)
	if relative == "" || strings.Contains(relative, "\\") || strings.HasPrefix(relative, "/") {
		return "", fmt.Errorf("manifest object key %q has an unsafe relative path", key)
	}
	for _, segment := range strings.Split(relative, "/") {
		if segment == "" || segment == "." || segment == ".." {
			return "", fmt.Errorf("manifest object key %q has an unsafe path segment", key)
		}
	}
	return relative, nil
}

func requireRetention(actual, expected time.Time, label string) error {
	if actual.IsZero() || actual.Before(expected) {
		return fmt.Errorf("%s Object Lock retention is missing or earlier than the committed reference", label)
	}
	return nil
}

func objectLockRequired(objects ObjectStore) bool {
	policy, ok := objects.(ObjectRetentionPolicy)
	return !ok || policy.ObjectLockEnabled()
}

func sameObjectVersion(a, b ObjectRef) bool {
	return a.Bucket == b.Bucket && a.Key == b.Key && a.VersionID == b.VersionID && a.Size == b.Size &&
		a.SHA256 == b.SHA256 && a.RetainUntil.Equal(b.RetainUntil)
}

func isSHA256(value string) bool {
	decoded, err := hex.DecodeString(value)
	return err == nil && len(decoded) == sha256.Size
}
