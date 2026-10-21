package ledgercmd

import (
	"context"
	"errors"
	"flag"
	"io"
	"net"
	"net/http"
	"strings"
	"time"

	"logvault/internal/ledger"
	"logvault/internal/s3store"
)

// Run serves the completeness ledger API until the caller's context is canceled.
func Run(ctx context.Context, args []string, getenv func(string) string) error {
	if getenv == nil {
		return errors.New("environment lookup is required")
	}
	flags := flag.NewFlagSet("logvault ledger", flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	listen := flags.String("listen", ":8080", "HTTP listen address (TLS must be provided by a trusted ingress)")
	region := flags.String("s3-region", getenv("AWS_REGION"), "state bucket region")
	bucket := flags.String("state-bucket", getenv("LOGVAULT_LEDGER_BUCKET"), "mutable S3 ledger state bucket")
	endpoint := flags.String("s3-endpoint", getenv("LOGVAULT_S3_ENDPOINT"), "optional S3-compatible endpoint")
	accessKey := flags.String("s3-access-key", getenv("AWS_ACCESS_KEY_ID"), "optional static S3 access key")
	secretKey := flags.String("s3-secret-key", getenv("AWS_SECRET_ACCESS_KEY"), "optional static S3 secret key")
	sessionToken := flags.String("s3-session-token", getenv("AWS_SESSION_TOKEN"), "optional S3 session token")
	prefix := flags.String("state-prefix", "ledger-state", "key prefix for mutable partition state")
	readerToken := flags.String("reader-token", getenv("LOGVAULT_LEDGER_BEARER_TOKEN"), "read-only proof bearer credential")
	writerToken := flags.String("writer-token", getenv("LOGVAULT_LEDGER_WRITER_TOKEN"), "writer receipt/seal bearer credential")
	writerID := flags.String("writer-id", getenv("LOGVAULT_LEDGER_WRITER_ID"), "identity assigned to the authenticated sealing writer")
	pathStyle := flags.Bool("s3-force-path-style", strings.EqualFold(getenv("LOGVAULT_S3_FORCE_PATH_STYLE"), "true"), "use path-style S3 addressing")
	if err := flags.Parse(args); err != nil {
		return errors.New("invalid ledger command line")
	}
	if flags.NArg() != 0 || strings.TrimSpace(*bucket) == "" || strings.TrimSpace(*region) == "" ||
		len(*readerToken) < 32 || len(*writerToken) < 32 || strings.TrimSpace(*writerID) == "" || *readerToken == *writerToken {
		return errors.New("ledger requires a state bucket, region, distinct reader and writer tokens of at least 32 bytes, and a writer ID")
	}
	store, err := s3store.New(ctx, s3store.Config{
		Bucket: *bucket, Region: *region, Endpoint: *endpoint,
		AccessKeyID: *accessKey, SecretAccessKey: *secretKey,
		SessionToken: *sessionToken, ForcePathStyle: *pathStyle,
	})
	if err != nil {
		return errors.New("configure ledger S3 state store")
	}
	repository, err := ledger.NewS3Repository(store, *bucket, *prefix)
	if err != nil {
		return errors.New("configure ledger repository")
	}
	service, err := ledger.NewService(repository)
	if err != nil {
		return errors.New("configure ledger service")
	}
	handler, err := ledger.NewHTTPHandler(service, ledger.HTTPConfig{
		ReaderBearerToken: *readerToken, WriterBearerToken: *writerToken, WriterID: *writerID,
	})
	if err != nil {
		return errors.New("configure ledger API")
	}
	server := &http.Server{
		Addr: *listen, Handler: handler, ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout: 10 * time.Second, WriteTimeout: 15 * time.Second,
		IdleTimeout: 60 * time.Second, MaxHeaderBytes: 16 << 10,
	}
	listener, err := net.Listen("tcp", *listen)
	if err != nil {
		return errors.New("start ledger API listener")
	}
	serveDone := make(chan error, 1)
	go func() { serveDone <- server.Serve(listener) }()
	select {
	case err := <-serveDone:
		if err != nil && !errors.Is(err, http.ErrServerClosed) {
			return errors.New("ledger API server failed")
		}
		return nil
	case <-ctx.Done():
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if err := server.Shutdown(shutdownCtx); err != nil {
			_ = server.Close()
			<-serveDone
			return errors.New("stop ledger API server")
		}
		err := <-serveDone
		if err != nil && !errors.Is(err, http.ErrServerClosed) {
			return errors.New("ledger API server failed")
		}
		return nil
	}
}
