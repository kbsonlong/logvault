package archive

import (
	"bytes"
	"context"
	"io"
	"testing"
	"time"

	"golang.org/x/time/rate"
)

func TestRateLimitedReaderWaitsForAvailableByteBudget(t *testing.T) {
	ctx := context.Background()
	limiter := rate.NewLimiter(rate.Limit(100), localReadLimiterBurst)
	if err := limiter.WaitN(ctx, localReadLimiterBurst); err != nil {
		t.Fatal(err)
	}
	reader := localReadLimited(withLocalReadLimiter(ctx, limiter), bytes.NewReader([]byte("x")))
	started := time.Now()
	data, err := io.ReadAll(reader)
	if err != nil {
		t.Fatal(err)
	}
	if string(data) != "x" {
		t.Fatalf("read %q, want x", data)
	}
	if elapsed := time.Since(started); elapsed < 5*time.Millisecond {
		t.Fatalf("read completed too quickly after exhausting tokens: %s", elapsed)
	}
}

func TestRateLimitedReaderCancellationStopsWaiting(t *testing.T) {
	limiter := rate.NewLimiter(rate.Limit(1), 1)
	if err := limiter.WaitN(context.Background(), 1); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	reader := localReadLimited(withLocalReadLimiter(ctx, limiter), bytes.NewReader([]byte("x")))
	_, err := reader.Read(make([]byte, 1))
	if err == nil {
		t.Fatal("read succeeded after cancellation")
	}
}

func TestRateLimitedReaderLeavesReaderUnchangedWithoutLimiter(t *testing.T) {
	reader := bytes.NewReader([]byte("unlimited"))
	if got := localReadLimited(context.Background(), reader); got != reader {
		t.Fatal("reader was wrapped when no limiter was configured")
	}
}

func TestRateLimitedReaderPreservesSeekableMultipartBody(t *testing.T) {
	ctx := withLocalReadLimiter(context.Background(), rate.NewLimiter(rate.Limit(1_000_000), localReadLimiterBurst))
	section := io.NewSectionReader(bytes.NewReader([]byte("multipart")), 0, int64(len("multipart")))
	limited := localReadLimited(ctx, section)
	if _, ok := limited.(io.ReadSeeker); !ok {
		t.Fatal("limited multipart reader lost its io.ReadSeeker contract")
	}
	if _, err := limited.(io.ReadSeeker).Seek(0, io.SeekStart); err != nil {
		t.Fatalf("seek limited reader: %v", err)
	}
	data, err := io.ReadAll(limited)
	if err != nil || string(data) != "multipart" {
		t.Fatalf("read limited multipart body: data=%q error=%v", data, err)
	}
}
