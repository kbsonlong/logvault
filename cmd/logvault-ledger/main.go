package main

import (
	"context"
	"flag"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"logvault/internal/ledger"
	"logvault/internal/s3store"
)

func main() {
	listen := flag.String("listen", ":8080", "HTTP listen address (TLS must be provided by a trusted ingress)")
	region := flag.String("s3-region", os.Getenv("AWS_REGION"), "state bucket region")
	bucket := flag.String("state-bucket", os.Getenv("LOGVAULT_LEDGER_BUCKET"), "mutable S3 ledger state bucket")
	endpoint := flag.String("s3-endpoint", os.Getenv("LOGVAULT_S3_ENDPOINT"), "optional S3-compatible endpoint")
	accessKey := flag.String("s3-access-key", os.Getenv("AWS_ACCESS_KEY_ID"), "optional static S3 access key")
	secretKey := flag.String("s3-secret-key", os.Getenv("AWS_SECRET_ACCESS_KEY"), "optional static S3 secret key")
	sessionToken := flag.String("s3-session-token", os.Getenv("AWS_SESSION_TOKEN"), "optional S3 session token")
	prefix := flag.String("state-prefix", "ledger-state", "key prefix for mutable partition state")
	readerToken := flag.String("reader-token", os.Getenv("LOGVAULT_LEDGER_BEARER_TOKEN"), "read-only proof bearer credential; also used by logvault-archive")
	writerToken := flag.String("writer-token", os.Getenv("LOGVAULT_LEDGER_WRITER_TOKEN"), "writer receipt/seal bearer credential")
	writerID := flag.String("writer-id", os.Getenv("LOGVAULT_LEDGER_WRITER_ID"), "identity assigned to the authenticated sealing writer")
	pathStyle := flag.Bool("s3-force-path-style", strings.EqualFold(os.Getenv("LOGVAULT_S3_FORCE_PATH_STYLE"), "true"), "use path-style S3 addressing")
	flag.Parse()

	if strings.TrimSpace(*bucket) == "" || strings.TrimSpace(*region) == "" || len(*readerToken) < 32 || len(*writerToken) < 32 || strings.TrimSpace(*writerID) == "" {
		log.Fatal("state bucket, S3 region, distinct reader and writer tokens of at least 32 bytes each, and writer ID are required")
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	store, err := s3store.New(ctx, s3store.Config{Bucket: *bucket, Region: *region, Endpoint: *endpoint,
		AccessKeyID: *accessKey, SecretAccessKey: *secretKey, SessionToken: *sessionToken, ForcePathStyle: *pathStyle})
	if err != nil {
		log.Fatalf("configure ledger S3 state store: %v", err)
	}
	repository, err := ledger.NewS3Repository(store, *bucket, *prefix)
	if err != nil {
		log.Fatalf("configure ledger repository: %v", err)
	}
	service, err := ledger.NewService(repository)
	if err != nil {
		log.Fatalf("configure ledger service: %v", err)
	}
	handler, err := ledger.NewHTTPHandler(service, ledger.HTTPConfig{ReaderBearerToken: *readerToken, WriterBearerToken: *writerToken, WriterID: *writerID})
	if err != nil {
		log.Fatalf("configure ledger API: %v", err)
	}
	server := &http.Server{Addr: *listen, Handler: handler, ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout: 10 * time.Second, WriteTimeout: 15 * time.Second, IdleTimeout: 60 * time.Second,
		MaxHeaderBytes: 16 << 10}
	go func() {
		<-ctx.Done()
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_ = server.Shutdown(shutdownCtx)
	}()
	log.Printf("logvault-ledger listening on %s", *listen)
	if err := server.ListenAndServe(); err != nil && err != http.ErrServerClosed {
		log.Fatalf("serve ledger API: %v", err)
	}
}
