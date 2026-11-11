package archive

import (
	"archive/tar"
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"io"
	"os"
	"strings"
	"testing"
)

func TestWriteTarPackReturnsVerifiableFileRanges(t *testing.T) {
	longPath := "nested/" + strings.Repeat("x", 180)
	contents := map[string][]byte{"a/one.bin": []byte("one"), "b/two.bin": []byte("second file"), longPath: []byte("long path payload")}
	filename := t.TempDir() + "/pack.tar"
	result, err := writeTarPack(filename, []packSource{
		{path: "a/one.bin", size: int64(len(contents["a/one.bin"])), open: func() (io.ReadCloser, error) { return io.NopCloser(bytes.NewReader(contents["a/one.bin"])), nil }},
		{path: "b/two.bin", size: int64(len(contents["b/two.bin"])), open: func() (io.ReadCloser, error) { return io.NopCloser(bytes.NewReader(contents["b/two.bin"])), nil }},
		{path: longPath, size: int64(len(contents[longPath])), open: func() (io.ReadCloser, error) { return io.NopCloser(bytes.NewReader(contents[longPath])), nil }},
	})
	if err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(filename)
	if err != nil {
		t.Fatal(err)
	}
	if int64(len(data)) != result.size || hex.EncodeToString(sha256Sum(data)) != result.sha256 {
		t.Fatalf("pack size or checksum mismatch: size=%d result=%d", len(data), result.size)
	}
	if len(result.files) != len(contents) {
		t.Fatalf("file ranges = %d, want %d", len(result.files), len(contents))
	}
	for _, entry := range result.files {
		if entry.offset < 0 || entry.length < 0 || entry.offset+entry.length > int64(len(data)) {
			t.Fatalf("invalid range %+v for pack size %d", entry, len(data))
		}
		payload := data[entry.offset : entry.offset+entry.length]
		want := contents[entry.path]
		if !bytes.Equal(payload, want) || hex.EncodeToString(sha256Sum(payload)) != entry.sha256 {
			t.Fatalf("range for %q did not recover source bytes", entry.path)
		}
	}
	tr := tar.NewReader(bytes.NewReader(data))
	for _, path := range []string{"a/one.bin", "b/two.bin", longPath} {
		h, err := tr.Next()
		if err != nil || h.Name != path {
			t.Fatalf("tar entry = %v, %v; want %q", h, err, path)
		}
		got, err := io.ReadAll(tr)
		if err != nil || !bytes.Equal(got, contents[path]) {
			t.Fatalf("tar payload for %q = %q, %v", path, got, err)
		}
	}
}

func TestWriteTarPackRejectsDuplicateAndUnsafePaths(t *testing.T) {
	for _, paths := range [][]string{{"same", "same"}, {"../escape"}} {
		t.Run(paths[0], func(t *testing.T) {
			var sources []packSource
			for _, name := range paths {
				sources = append(sources, packSource{path: name, size: 0, open: func() (io.ReadCloser, error) { return io.NopCloser(bytes.NewReader(nil)), nil }})
			}
			if _, err := writeTarPack(t.TempDir()+"/pack.tar", sources); err == nil {
				t.Fatal("writeTarPack succeeded for invalid paths")
			}
		})
	}
}

func sha256Sum(data []byte) []byte {
	sum := sha256.Sum256(data)
	return sum[:]
}
