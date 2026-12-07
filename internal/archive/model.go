package archive

import (
	"context"
	"errors"
	"io"
	"time"
)

var (
	ErrNotFound                = errors.New("archive state not found")
	ErrConflict                = errors.New("archive state conflict")
	ErrAlreadyCommitted        = errors.New("partition already has a committed archive")
	ErrNeedsReconciliation     = errors.New("partition requires manual reconciliation")
	ErrMultipartUploadNotFound = errors.New("multipart upload not found")
)

type Status string

const (
	StatusPending             Status = "PENDING"
	StatusLocked              Status = "LOCKED"
	StatusSnapshotted         Status = "SNAPSHOTTED"
	StatusUploading           Status = "UPLOADING"
	StatusUploaded            Status = "UPLOADED"
	StatusVerified            Status = "VERIFIED"
	StatusCommitDecided       Status = "COMMIT_DECIDED"
	StatusCommitted           Status = "COMMITTED"
	StatusNeedsReconciliation Status = "NEEDS_RECONCILIATION"
	StatusFailed              Status = "FAILED"
)

type CleanupStatus string

const (
	CleanupPending   CleanupStatus = "PENDING"
	CleanupSucceeded CleanupStatus = "SUCCEEDED"
	CleanupFailed    CleanupStatus = "FAILED"
)

// State is the durable per-partition record. CAS must be implemented by the
// state store; a Lease alone is not a commit fence.
type State struct {
	SchemaVersion        int                            `json:"schema_version"`
	EncryptionKeyID      string                         `json:"encryption_key_id,omitempty"`
	PartitionID          string                         `json:"partition_id"`
	Region               string                         `json:"region"`
	ClusterName          string                         `json:"cluster_name,omitempty"`
	StorageID            string                         `json:"storage_id,omitempty"`
	PartitionDate        string                         `json:"partition_date"`
	ObjectPrefix         string                         `json:"object_prefix,omitempty"`
	Status               Status                         `json:"status"`
	ActiveAttemptID      string                         `json:"active_attempt_id,omitempty"`
	ActiveSourceInstance string                         `json:"active_source_instance,omitempty"`
	FencingToken         int64                          `json:"fencing_token"`
	CommittedGeneration  int64                          `json:"committed_generation"`
	Committed            *CommitRef                     `json:"committed,omitempty"`
	PendingCommit        *CommitRef                     `json:"pending_commit,omitempty"`
	Uploads              map[string]MultipartCheckpoint `json:"multipart_uploads,omitempty"`
	SnapshotPaths        []string                       `json:"snapshot_paths,omitempty"`
	// AttemptObjects is an in-process audit trail only. The durable object list
	// is the immutable manifest; duplicating every ObjectRef in the mutable
	// partition state can exceed S3's practical state-record size limit for
	// snapshots containing thousands of files.
	AttemptObjects     []ObjectRef         `json:"-"`
	SupersededAttempts []SupersededAttempt `json:"superseded_attempts,omitempty"`
	CleanupStatus      CleanupStatus       `json:"cleanup_status,omitempty"`
	UpdatedAt          time.Time           `json:"updated_at"`
}

// SupersededAttempt retains the durable cleanup information for an abandoned
// source attempt. Unfinished MPUs are aborted before a replacement source is
// allowed to create a snapshot. Completed immutable objects are already
// immutable and remain discoverable under their attempt prefix.
type SupersededAttempt struct {
	AttemptID      string                         `json:"attempt_id,omitempty"`
	SourceInstance string                         `json:"source_instance,omitempty"`
	SnapshotPaths  []string                       `json:"snapshot_paths,omitempty"`
	Uploads        map[string]MultipartCheckpoint `json:"multipart_uploads,omitempty"`
	// Objects is retained for in-process provenance, but is intentionally not
	// serialized into the mutable state record. The attempt manifest remains
	// the durable source of truth for completed objects.
	Objects                  []ObjectRef `json:"-"`
	MultipartCleanupComplete bool        `json:"multipart_cleanup_complete,omitempty"`
}

type CommitRef struct {
	AttemptID         string    `json:"attempt_id"`
	ArchiveGeneration int64     `json:"archive_generation"`
	FencingToken      int64     `json:"fencing_token"`
	Manifest          ObjectRef `json:"manifest"`
	Commit            ObjectRef `json:"commit,omitempty"`
	ManifestSHA256    string    `json:"manifest_sha256"`
	SourceInstance    string    `json:"source_instance"`
	DecidedAt         time.Time `json:"decided_at"`
}

type ObjectRef struct {
	Bucket         string    `json:"bucket"`
	Key            string    `json:"key"`
	VersionID      string    `json:"version_id"`
	ETag           string    `json:"etag,omitempty"`
	Size           int64     `json:"size"`
	SHA256         string    `json:"sha256"`
	ChecksumSHA256 string    `json:"-"` // transient S3 upload response checksum
	RetainUntil    time.Time `json:"retain_until"`
}

// MultipartCheckpoint is durable progress for one snapshot file. S3 remains
// authoritative for uploaded parts; ListMultipartParts reconciles a part
// accepted just before a process crash.
type MultipartCheckpoint struct {
	Bucket      string          `json:"bucket"`
	Key         string          `json:"key"`
	UploadID    string          `json:"upload_id"`
	Size        int64           `json:"size"`
	PartSize    int64           `json:"part_size"`
	SHA256      string          `json:"sha256"`
	RetainUntil time.Time       `json:"retain_until"`
	Parts       []MultipartPart `json:"parts,omitempty"`
}

type MultipartPart struct {
	Number         int32  `json:"number"`
	ETag           string `json:"etag"`
	ChecksumSHA256 string `json:"checksum_sha256"`
	Size           int64  `json:"size"`
}

type FileEntry struct {
	// Key, VersionID, and RetainUntil identify a standalone object in schema v1
	// and for raw entries in the v2 file layout. Path is the restored relative
	// path. PackID and the byte range identify packed contents in that layout.
	Key         string    `json:"key,omitempty"`
	Path        string    `json:"path,omitempty"`
	Storage     string    `json:"storage,omitempty"`
	PackID      string    `json:"pack_id,omitempty"`
	Offset      int64     `json:"offset,omitempty"`
	Length      int64     `json:"length,omitempty"`
	Size        int64     `json:"size"`
	SHA256      string    `json:"sha256"`
	VersionID   string    `json:"version_id,omitempty"`
	RetainUntil time.Time `json:"retain_until,omitempty"`
}

// PackEntry identifies one immutable object containing multiple small files.
// File offsets in the manifest are relative to the beginning of this object.
type PackEntry struct {
	ID          string    `json:"id"`
	Key         string    `json:"key"`
	VersionID   string    `json:"version_id,omitempty"`
	Size        int64     `json:"size"`
	SHA256      string    `json:"sha256"`
	RetainUntil time.Time `json:"retain_until,omitempty"`
}

// FileIndexRef points to a bounded immutable file-index object referenced by a
// schema v3 root manifest.
type FileIndexRef struct {
	Key         string    `json:"key"`
	VersionID   string    `json:"version_id,omitempty"`
	Size        int64     `json:"size"`
	SHA256      string    `json:"sha256"`
	FileCount   int       `json:"file_count"`
	RetainUntil time.Time `json:"retain_until,omitempty"`
}

type Manifest struct {
	Encryption        string         `json:"encryption,omitempty"`
	SchemaVersion     int            `json:"schema_version"`
	Project           string         `json:"project"`
	Region            string         `json:"region"`
	ClusterName       string         `json:"cluster_name,omitempty"`
	StorageID         string         `json:"storage_id,omitempty"`
	Partition         string         `json:"partition"`
	PartitionID       string         `json:"partition_id"`
	SourceInstance    string         `json:"source_instance"`
	AttemptID         string         `json:"attempt_id"`
	ArchiveGeneration int64          `json:"archive_generation"`
	FencingToken      int64          `json:"fencing_token"`
	RetainUntil       time.Time      `json:"retain_until"`
	FileCount         int            `json:"file_count"`
	Files             []FileEntry    `json:"files,omitempty"`
	Packs             []PackEntry    `json:"packs,omitempty"`
	FileIndexes       []FileIndexRef `json:"file_indexes,omitempty"`
	FileLayoutVersion int            `json:"file_layout_version,omitempty"`
	Verified          bool           `json:"verified"`
	CreatedAt         time.Time      `json:"created_at"`
}

type ArchiveLease interface {
	Context() context.Context
	Renew(ctx context.Context) error
	Release(ctx context.Context) error
	Identity() string
	FenceToken() int64
}

type LeaseManager interface {
	Acquire(ctx context.Context, partitionID string) (ArchiveLease, error)
}

type StateStore interface {
	Load(ctx context.Context, partitionID string) (State, string, error)
	Create(ctx context.Context, state State) (string, error)
	CompareAndSwap(ctx context.Context, state State, etag string) (string, error)
}

type ObjectStore interface {
	PutImmutable(ctx context.Context, key string, body io.Reader, size int64, sha256Hex string, retainUntil time.Time) (ObjectRef, error)
	Get(ctx context.Context, key, versionID string) (io.ReadCloser, ObjectRef, error)
}

// ObjectRetentionPolicy is implemented by object stores that can report
// whether archive objects are expected to carry S3 Object Lock retention.
// Stores that do not implement it retain the historical strict verification
// behavior used by the in-memory and test stores.
type ObjectRetentionPolicy interface {
	ObjectLockEnabled() bool
}

// ResumableObjectStore adds multipart operations for snapshot files. The
// archive service persists each returned part in State.Uploads after upload.
type ResumableObjectStore interface {
	BeginMultipart(ctx context.Context, checkpoint MultipartCheckpoint) (MultipartCheckpoint, error)
	ListMultipartParts(ctx context.Context, checkpoint MultipartCheckpoint) (MultipartCheckpoint, error)
	UploadMultipartPart(ctx context.Context, checkpoint MultipartCheckpoint, number int32, body io.Reader, size int64) (MultipartPart, error)
	CompleteMultipart(ctx context.Context, checkpoint MultipartCheckpoint) (ObjectRef, error)
}

// CompletedMultipartObjectVerifier confirms that an object discovered after a
// lost MPU is the exact completed version with the requested size, digest, and
// retention before its durable upload checkpoint is cleared.
type CompletedMultipartObjectVerifier interface {
	VerifyCompletedMultipartObject(ctx context.Context, object ObjectRef, size int64, sha256Hex string, retainUntil time.Time) error
}

// MultipartAborter is an optional capability for releasing abandoned uploads.
// A source switch with outstanding checkpoints fails closed if this capability
// is unavailable or an abort cannot be confirmed.
type MultipartAborter interface {
	AbortMultipart(ctx context.Context, checkpoint MultipartCheckpoint) error
}

type SnapshotSource interface {
	CreateSnapshot(ctx context.Context, partitionDate string) ([]string, error)
	ListSnapshots(ctx context.Context) ([]string, error)
	DeleteSnapshot(ctx context.Context, snapshotPath string) error
}

// SnapshotFile describes one file exposed by a snapshot source. Path is a
// slash-separated path relative to the snapshot ID returned by CreateSnapshot.
type SnapshotFile struct {
	Path string
	Size int64
}

// SnapshotFileSource is an optional capability for snapshot sources whose
// files are not present in the controller's local filesystem.
type SnapshotFileSource interface {
	ListSnapshotFiles(ctx context.Context, snapshotID string) ([]SnapshotFile, error)
	OpenSnapshotFile(ctx context.Context, snapshotID, relativePath string) (io.ReadSeekCloser, error)
}
