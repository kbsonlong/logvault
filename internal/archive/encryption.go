package archive

import (
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
)

const encryptionFormat = "aes-256-gcm-chunked-v1"
const encryptionChunk = 1 << 20

var encryptionMagic = []byte("LVENC001")

// The object-specific key includes the plaintext digest and archive path. This
// makes encryption reproducible across multipart retries while ensuring that a
// changed plaintext or a different object never reuses the same GCM key/nonce.
func encryptionKeyID(key []byte) string {
	if len(key) == 0 {
		return ""
	}
	h := hmac.New(sha256.New, key)
	h.Write([]byte("logvault key identity v1"))
	return hex.EncodeToString(h.Sum(nil))
}
func encryptionAEAD(key []byte, identity string, digest []byte) (cipher.AEAD, error) {
	h := hmac.New(sha256.New, key)
	h.Write([]byte("logvault data key v1\x00"))
	h.Write([]byte(identity))
	h.Write([]byte{0})
	h.Write(digest)
	b, err := aes.NewCipher(h.Sum(nil))
	if err != nil {
		return nil, err
	}
	return cipher.NewGCM(b)
}
func encryptionNonce(n uint64) []byte {
	b := make([]byte, 12)
	binary.BigEndian.PutUint64(b[4:], n)
	return b
}
func encryptFile(ctx context.Context, in io.ReadSeeker, name string, key []byte, identity string, size int64) (int64, error) {
	h := sha256.New()
	n, err := io.Copy(h, localReadLimited(ctx, in))
	if err != nil {
		return 0, err
	}
	if n != size {
		return 0, errors.New("snapshot size changed during encryption")
	}
	if _, err = in.Seek(0, io.SeekStart); err != nil {
		return 0, err
	}
	digest := h.Sum(nil)
	a, err := encryptionAEAD(key, identity, digest)
	if err != nil {
		return 0, err
	}
	out, err := os.OpenFile(name, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		return 0, err
	}
	defer out.Close()
	header := make([]byte, 48)
	copy(header, encryptionMagic)
	binary.BigEndian.PutUint64(header[8:16], uint64(size))
	copy(header[16:], digest)
	if _, err = out.Write(header); err != nil {
		return 0, err
	}
	buf := make([]byte, encryptionChunk)
	remaining := size
	var idx uint64
	check := sha256.New()
	for {
		if err = ctx.Err(); err != nil {
			return 0, err
		}
		want := int64(len(buf))
		if remaining < want {
			want = remaining
		}
		if _, err = io.ReadFull(localReadLimited(ctx, in), buf[:want]); err != nil {
			return 0, err
		}
		check.Write(buf[:want])
		sealed := a.Seal(nil, encryptionNonce(idx), buf[:want], header)
		if _, err = out.Write(sealed); err != nil {
			return 0, err
		}
		remaining -= want
		idx++
		if remaining == 0 {
			break
		}
	}
	var extra [1]byte
	nread, e := in.Read(extra[:])
	if nread != 0 || (e != nil && e != io.EOF) || !hmac.Equal(check.Sum(nil), digest) {
		return 0, errors.New("snapshot changed during encryption")
	}
	if err = out.Close(); err != nil {
		return 0, err
	}
	return int64(len(header)) + size + int64(idx)*int64(a.Overhead()), nil
}
func decryptFile(ctx context.Context, name string, key []byte, identity string) error {
	in, err := os.Open(name)
	if err != nil {
		return err
	}
	defer in.Close()
	header := make([]byte, 48)
	if _, err = io.ReadFull(in, header); err != nil {
		return err
	}
	if !hmac.Equal(header[:8], encryptionMagic) {
		return errors.New("invalid encrypted file header")
	}
	size := binary.BigEndian.Uint64(header[8:16])
	info, err := in.Stat()
	if err != nil {
		return err
	}
	if size > uint64(info.Size()) {
		return errors.New("invalid encrypted file size")
	}
	a, err := encryptionAEAD(key, identity, header[16:])
	if err != nil {
		return err
	}
	out, err := os.CreateTemp(filepath.Dir(name), ".logvault-decrypt-*")
	if err != nil {
		return err
	}
	tmp := out.Name()
	defer os.Remove(tmp)
	defer out.Close()
	remaining := size
	var idx uint64
	hash := sha256.New()
	for {
		if err = ctx.Err(); err != nil {
			return err
		}
		want := uint64(encryptionChunk)
		if remaining < want {
			want = remaining
		}
		buf := make([]byte, int(want)+a.Overhead())
		if _, err = io.ReadFull(in, buf); err != nil {
			return err
		}
		plain, err := a.Open(nil, encryptionNonce(idx), buf, header)
		if err != nil {
			return errors.New("encrypted file authentication failed")
		}
		hash.Write(plain)
		if _, err = out.Write(plain); err != nil {
			return err
		}
		remaining -= want
		idx++
		if remaining == 0 {
			break
		}
	}
	var extra [1]byte
	n, e := in.Read(extra[:])
	if n != 0 || e != io.EOF || !hmac.Equal(hash.Sum(nil), header[16:]) {
		return errors.New("encrypted file integrity check failed")
	}
	if err = out.Close(); err != nil {
		return err
	}
	if err = in.Close(); err != nil {
		return err
	}
	return os.Rename(tmp, name)
}
func decryptStage(ctx context.Context, stage, prefix string, manifest Manifest, key []byte) error {
	for _, entry := range manifest.Files {
		relative := entry.Path
		if relative == "" {
			var err error
			relative, err = restoreRelativePath(entry.Key, prefix+"data/")
			if err != nil {
				return err
			}
		}
		if err := decryptFile(ctx, filepath.Join(stage, filepath.FromSlash(relative)), key, prefix+relative); err != nil {
			return fmt.Errorf("decrypt %q: %w", relative, err)
		}
	}
	return nil
}

// LoadEncryptionKey reads exactly 32 raw random bytes from a local file.
func LoadEncryptionKey(path string) ([]byte, error) {
	if path == "" {
		return nil, nil
	}
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read encryption key: %w", err)
	}
	if len(b) != 32 {
		return nil, errors.New("encryption key file must contain exactly 32 raw bytes")
	}
	return b, nil
}
