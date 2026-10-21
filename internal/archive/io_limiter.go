package archive

import (
	"context"
	"io"

	"golang.org/x/time/rate"
)

const localReadLimiterBurst = 64 << 10

type localReadLimiterContextKey struct{}

func withLocalReadLimiter(ctx context.Context, limiter *rate.Limiter) context.Context {
	return context.WithValue(ctx, localReadLimiterContextKey{}, limiter)
}

func localReadLimited(ctx context.Context, reader io.Reader) io.Reader {
	limiter, _ := ctx.Value(localReadLimiterContextKey{}).(*rate.Limiter)
	if limiter == nil {
		return reader
	}
	limited := &rateLimitedReader{ctx: ctx, reader: reader, limiter: limiter}
	if seeker, ok := reader.(io.ReadSeeker); ok {
		return &rateLimitedReadSeeker{rateLimitedReader: limited, seeker: seeker}
	}
	return limited
}

// rateLimitedReader bounds the bytes made available to the archive pipeline.
// It caps each underlying read to the limiter burst so readers cannot buffer
// an unbounded amount while waiting for a rate token.
type rateLimitedReader struct {
	ctx     context.Context
	reader  io.Reader
	limiter *rate.Limiter
}

func (r *rateLimitedReader) Read(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	if len(p) > localReadLimiterBurst {
		p = p[:localReadLimiterBurst]
	}
	n, readErr := r.reader.Read(p)
	if n > 0 {
		if err := r.limiter.WaitN(r.ctx, n); err != nil {
			return 0, err
		}
	}
	return n, readErr
}

// rateLimitedReadSeeker preserves the seek contract required by multipart S3
// uploads, whose adapter hashes and rewinds each part before sending it.
type rateLimitedReadSeeker struct {
	*rateLimitedReader
	seeker io.ReadSeeker
}

func (r *rateLimitedReadSeeker) Seek(offset int64, whence int) (int64, error) {
	return r.seeker.Seek(offset, whence)
}
