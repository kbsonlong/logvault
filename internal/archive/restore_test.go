package archive

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"testing"
)

func TestDownloadCommittedArchiveVerifiesAndPublishesFiles(t *testing.T) {
	root := t.TempDir()
	source := &testSnapshotSource{root: root}
	states := newTestStateStore()
	objects := newTestObjectStore()
	service := testService(root, source, states, objects)
	committed, err := service.Archive(context.Background(), "20261019")
	if err != nil {
		t.Fatal(err)
	}

	destination := filepath.Join(t.TempDir(), "restored")
	manifest, err := DownloadCommittedArchive(context.Background(), states, objects, committed.PartitionID, destination)
	if err != nil {
		t.Fatal(err)
	}
	if !manifest.Verified || manifest.ArchiveGeneration != committed.CommittedGeneration {
		t.Fatalf("downloaded manifest does not describe the authoritative generation: %+v", manifest)
	}
	data, err := os.ReadFile(filepath.Join(destination, "snapshot-0000", "partition.dat"))
	if err != nil {
		t.Fatal(err)
	}
	if string(data) != "verified archive payload" {
		t.Fatalf("restored data = %q", data)
	}
	if _, err := DownloadCommittedArchive(context.Background(), states, objects, committed.PartitionID, destination); err == nil {
		t.Fatal("download overwrote an existing destination")
	}
}

func TestDownloadCommittedArchiveRejectsCorruptDataWithoutPublishing(t *testing.T) {
	root := t.TempDir()
	source := &testSnapshotSource{root: root}
	states := newTestStateStore()
	objects := newTestObjectStore()
	service := testService(root, source, states, objects)
	committed, err := service.Archive(context.Background(), "20261019")
	if err != nil {
		t.Fatal(err)
	}
	manifestBytes := objects.values[committed.Committed.Manifest.Key].content
	var manifest Manifest
	if err := json.Unmarshal(manifestBytes, &manifest); err != nil {
		t.Fatal(err)
	}
	dataObject := objects.values[manifest.Files[0].Key]
	dataObject.content[0] ^= 0xff
	objects.values[manifest.Files[0].Key] = dataObject

	destination := filepath.Join(t.TempDir(), "restored")
	if _, err := DownloadCommittedArchive(context.Background(), states, objects, committed.PartitionID, destination); err == nil {
		t.Fatal("download accepted data with a mismatched SHA-256")
	}
	if _, err := os.Stat(destination); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("failed restore published a destination: stat error=%v", err)
	}
}

func TestDownloadPackedArchiveRejectsCorruptPackWithoutPublishing(t *testing.T) {
	root := t.TempDir()
	source := &testSnapshotSource{root: root}
	states := newTestStateStore()
	objects := newTestObjectStore()
	service := testService(root, source, states, objects)
	service.Config.PackSmallFilesBelow = 1 << 20
	committed, err := service.Archive(context.Background(), "20261019")
	if err != nil {
		t.Fatal(err)
	}
	manifestBytes := objects.values[committed.Committed.Manifest.Key].content
	var manifest Manifest
	if err := json.Unmarshal(manifestBytes, &manifest); err != nil {
		t.Fatal(err)
	}
	if len(manifest.Packs) != 1 {
		t.Fatalf("manifest has %d packs, want one", len(manifest.Packs))
	}
	pack := objects.values[manifest.Packs[0].Key]
	pack.content[0] ^= 0xff
	objects.values[manifest.Packs[0].Key] = pack

	destination := filepath.Join(t.TempDir(), "restored")
	if _, err := DownloadCommittedArchive(context.Background(), states, objects, committed.PartitionID, destination); err == nil {
		t.Fatal("download accepted a pack with a mismatched SHA-256")
	}
	if _, err := os.Stat(destination); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("failed packed restore published a destination: stat error=%v", err)
	}
}

func TestRestoreRelativePathRejectsTraversalAndForeignAttempts(t *testing.T) {
	prefix := "prefix/attempt-one/data/"
	tests := []struct {
		name string
		key  string
		want string
	}{
		{name: "nested file", key: prefix + "snapshot-0000/partition.dat", want: "snapshot-0000/partition.dat"},
		{name: "parent traversal", key: prefix + "../outside", want: ""},
		{name: "foreign attempt", key: "prefix/attempt-two/data/partition.dat", want: ""},
		{name: "backslash", key: prefix + "..\\outside", want: ""},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			got, err := restoreRelativePath(test.key, prefix)
			if test.want == "" {
				if err == nil {
					t.Fatalf("restoreRelativePath(%q) = %q, want an error", test.key, got)
				}
				return
			}
			if err != nil || got != test.want {
				t.Fatalf("restoreRelativePath(%q) = %q, %v; want %q", test.key, got, err, test.want)
			}
		})
	}
}
