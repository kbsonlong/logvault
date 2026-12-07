package archive

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestEncryptedArchiveRestore(t *testing.T) {
	for _, pack := range []bool{false, true} {
		t.Run(map[bool]string{false: "raw", true: "packed"}[pack], func(t *testing.T) {
			root := t.TempDir()
			payload := bytes.Repeat([]byte("secret contents and data "), 50000)
			source := &testSnapshotSource{root: root, content: payload}
			states := newTestStateStore()
			objects := newTestObjectStore()
			svc := testService(root, source, states, objects)
			key := bytes.Repeat([]byte{42}, 32)
			svc.Config.EncryptionKey = key
			if pack {
				svc.Config.PackSmallFilesBelow = 2 << 20
			}
			state, err := svc.Archive(context.Background(), "20261019")
			if err != nil {
				t.Fatal(err)
			}
			for name, object := range objects.values {
				if strings.Contains(name, "/data/") && bytes.Contains(object.content, []byte("secret contents and data")) {
					t.Fatal("plaintext stored in archive data")
				}
			}
			dest := filepath.Join(t.TempDir(), "restore")
			if _, err = DownloadCommittedArchive(context.Background(), states, objects, state.PartitionID, dest, key); err != nil {
				t.Fatal(err)
			}
			got, err := os.ReadFile(filepath.Join(dest, "snapshot-0000", "partition.dat"))
			if err != nil || !bytes.Equal(got, payload) {
				t.Fatalf("restored data mismatch: %v", err)
			}
			for _, bad := range [][]byte{nil, bytes.Repeat([]byte{3}, 32)} {
				target := filepath.Join(t.TempDir(), "wrong-key")
				if _, err := DownloadCommittedArchive(context.Background(), states, objects, state.PartitionID, target, bad); err == nil {
					t.Fatal("wrong or missing key accepted")
				}
				if _, err := os.Stat(target); !os.IsNotExist(err) {
					t.Fatal("failed restore published output")
				}
			}
		})
	}
}
func TestEncryptionDeterministicAndAuthenticated(t *testing.T) {
	key := bytes.Repeat([]byte{1}, 32)
	data := bytes.Repeat([]byte("a"), encryptionChunk+11)
	dir := t.TempDir()
	first := filepath.Join(dir, "a")
	second := filepath.Join(dir, "b")
	for _, p := range []string{first, second} {
		if _, err := encryptFile(context.Background(), bytes.NewReader(data), p, key, "identity", int64(len(data))); err != nil {
			t.Fatal(err)
		}
	}
	a, _ := os.ReadFile(first)
	b, _ := os.ReadFile(second)
	if !bytes.Equal(a, b) {
		t.Fatal("retry encryption changed")
	}
	a[len(a)-1] ^= 1
	if err := os.WriteFile(first, a, 0600); err != nil {
		t.Fatal(err)
	}
	if err := decryptFile(context.Background(), first, key, "identity"); err == nil {
		t.Fatal("tampered ciphertext accepted")
	}
	if err := decryptFile(context.Background(), second, key, "identity"); err != nil {
		t.Fatal(err)
	}
	got, _ := os.ReadFile(second)
	if !bytes.Equal(got, data) {
		t.Fatal("plaintext mismatch")
	}
}

func TestEncryptedArchiveResumesMultipart(t *testing.T) {
	root := t.TempDir()
	source := &testSnapshotSource{root: root, content: bytes.Repeat([]byte("retry-data"), 700000)}
	states := newTestStateStore()
	objects := &testMultipartStore{testObjectStore: newTestObjectStore(), parts: map[string]map[int32][]byte{}, partUploads: map[string]map[int32]int{}, failPartNumber: 1}
	svc := testService(root, source, states, objects)
	svc.Config.EncryptionKey = bytes.Repeat([]byte{7}, 32)
	svc.Config.MultipartThreshold = 5 << 20
	if _, err := svc.Archive(context.Background(), "20261019"); err == nil {
		t.Fatal("expected injected upload failure")
	}
	svc.Config.EncryptionKey = bytes.Repeat([]byte{8}, 32)
	if _, err := svc.Archive(context.Background(), "20261019"); err == nil {
		t.Fatal("changed key accepted")
	}
	svc.Config.EncryptionKey = bytes.Repeat([]byte{7}, 32)
	state, err := svc.Archive(context.Background(), "20261019")
	if err != nil {
		t.Fatal(err)
	}
	dest := filepath.Join(t.TempDir(), "out")
	if _, err = DownloadCommittedArchive(context.Background(), states, objects, state.PartitionID, dest, svc.Config.EncryptionKey); err != nil {
		t.Fatal(err)
	}
	got, err := os.ReadFile(filepath.Join(dest, "snapshot-0000", "partition.dat"))
	if err != nil || !bytes.Equal(got, source.content) {
		t.Fatalf("restore mismatch: %v", err)
	}
}
func TestEncryptEmptyFile(t *testing.T) {
	key := bytes.Repeat([]byte{9}, 32)
	path := filepath.Join(t.TempDir(), "empty")
	if _, err := encryptFile(context.Background(), bytes.NewReader(nil), path, key, "empty", 0); err != nil {
		t.Fatal(err)
	}
	if err := decryptFile(context.Background(), path, key, "empty"); err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(path)
	if err != nil || len(data) != 0 {
		t.Fatalf("empty restore: %v", err)
	}
}
