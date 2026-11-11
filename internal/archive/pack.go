package archive

import (
	"archive/tar"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path"
	"strings"
	"time"
)

// packSource is one snapshot file selected for a tar pack. open must return a
// fresh reader positioned at byte zero each time it is called.
type packSource struct {
	path string
	size int64
	open func() (io.ReadCloser, error)
}

type packedFile struct {
	path   string
	offset int64
	length int64
	size   int64
	sha256 string
}

type packResult struct {
	size   int64
	sha256 string
	files  []packedFile
}

type countingWriter struct {
	w io.Writer
	n int64
}

func (w *countingWriter) Write(p []byte) (int, error) {
	n, err := w.w.Write(p)
	w.n += int64(n)
	return n, err
}

// writeTarPack writes a deterministic, uncompressed tar pack and returns the
// byte ranges and checksums needed to restore each source file independently.
func writeTarPack(filename string, sources []packSource) (result packResult, err error) {
	if len(sources) == 0 {
		return result, errors.New("tar pack requires at least one file")
	}
	f, err := os.OpenFile(filename, os.O_CREATE|os.O_EXCL|os.O_RDWR, 0o600)
	if err != nil {
		return result, fmt.Errorf("create tar pack: %w", err)
	}
	defer func() {
		if closeErr := f.Close(); err == nil && closeErr != nil {
			err = closeErr
		}
		if err != nil {
			_ = os.Remove(filename)
		}
	}()

	cw := &countingWriter{w: f}
	tw := tar.NewWriter(cw)
	seen := make(map[string]struct{}, len(sources))
	for _, source := range sources {
		clean := path.Clean(source.path)
		if source.size < 0 || source.open == nil || clean == "." || clean == ".." || strings.HasPrefix(clean, "../") || strings.HasPrefix(clean, "/") || strings.Contains(source.path, "\\") {
			return result, fmt.Errorf("invalid tar pack source %q", source.path)
		}
		if _, ok := seen[clean]; ok {
			return result, fmt.Errorf("duplicate tar pack path %q", clean)
		}
		seen[clean] = struct{}{}
		header := &tar.Header{Name: clean, Mode: 0o600, Size: source.size, Typeflag: tar.TypeReg, ModTime: time.Unix(0, 0).UTC(), Format: tar.FormatUSTAR}
		if err := tw.WriteHeader(header); err != nil {
			return result, fmt.Errorf("write tar header for %q: %w", clean, err)
		}
		entryHash := sha256.New()
		reader, err := source.open()
		if err != nil {
			return result, fmt.Errorf("open pack source %q: %w", clean, err)
		}
		start := cw.n
		written, copyErr := io.CopyN(io.MultiWriter(tw, entryHash), reader, source.size)
		closeErr := reader.Close()
		if copyErr != nil || closeErr != nil || written != source.size {
			return result, fmt.Errorf("copy pack source %q (%d/%d bytes): %w", clean, written, source.size, errors.Join(copyErr, closeErr))
		}
		result.files = append(result.files, packedFile{path: clean, offset: start, length: written, size: source.size, sha256: hex.EncodeToString(entryHash.Sum(nil))})
	}
	if err := tw.Close(); err != nil {
		return result, fmt.Errorf("finish tar pack: %w", err)
	}
	info, err := f.Stat()
	if err != nil {
		return result, fmt.Errorf("stat tar pack: %w", err)
	}
	result.size = info.Size()
	if _, err := f.Seek(0, io.SeekStart); err != nil {
		return result, fmt.Errorf("rewind tar pack: %w", err)
	}
	wholeHash := sha256.New()
	if _, err := io.Copy(wholeHash, f); err != nil {
		return result, fmt.Errorf("hash tar pack: %w", err)
	}
	result.sha256 = hex.EncodeToString(wholeHash.Sum(nil))
	return result, nil
}
