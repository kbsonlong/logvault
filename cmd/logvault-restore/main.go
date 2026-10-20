package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"strings"
	"syscall"

	"logvault/internal/archive"
	"logvault/internal/s3store"
)

type config struct {
	region          string
	archiveBucket   string
	stateBucket     string
	endpoint        string
	accessKeyID     string
	secretAccessKey string
	sessionToken    string
}

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, os.Args[1:], os.LookupEnv, os.Stdout); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run(ctx context.Context, args []string, lookupEnv func(string) (string, bool), output io.Writer) error {
	flags := flag.NewFlagSet("logvault-restore", flag.ContinueOnError)
	flags.SetOutput(output)
	flags.Usage = func() {
		fmt.Fprintln(output, "usage: logvault-restore --partition <region>/YYYYMMDD --destination <new-directory>")
		flags.PrintDefaults()
	}
	partition := flags.String("partition", "", "authoritative partition ID in <region>/YYYYMMDD form")
	destination := flags.String("destination", "", "new directory for the verified snapshot files")
	if err := flags.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return fmt.Errorf("parse arguments: %w", err)
	}
	if flags.NArg() != 0 || strings.TrimSpace(*partition) == "" || strings.TrimSpace(*destination) == "" {
		return errors.New("usage: logvault-restore --partition <region>/YYYYMMDD --destination <new-directory>")
	}
	cfg, err := loadConfig(lookupEnv)
	if err != nil {
		return err
	}
	archiveStore, err := newStore(ctx, cfg, cfg.archiveBucket)
	if err != nil {
		return fmt.Errorf("create archive S3 client: %w", err)
	}
	stateStore, err := newStore(ctx, cfg, cfg.stateBucket)
	if err != nil {
		return fmt.Errorf("create state S3 client: %w", err)
	}
	manifest, err := archive.DownloadCommittedArchive(ctx, archive.S3StateStore{Store: stateStore}, archive.S3Objects{Store: archiveStore}, *partition, *destination)
	if err != nil {
		return fmt.Errorf("download committed archive: %w", err)
	}
	_, err = fmt.Fprintf(output, "verified partition=%s generation=%d files=%d destination=%s\n", manifest.PartitionID, manifest.ArchiveGeneration, manifest.FileCount, *destination)
	return err
}

func loadConfig(lookupEnv func(string) (string, bool)) (config, error) {
	if lookupEnv == nil {
		return config{}, errors.New("environment lookup is required")
	}
	cfg := config{
		region:          firstEnv(lookupEnv, "LOGVAULT_S3_REGION", "LOGVAULT_MINIO_REGION", "AWS_REGION"),
		archiveBucket:   firstEnv(lookupEnv, "LOGVAULT_ARCHIVE_BUCKET", "LOGVAULT_MINIO_BUCKET"),
		stateBucket:     firstEnv(lookupEnv, "LOGVAULT_STATE_BUCKET", "LOGVAULT_MINIO_STATE_BUCKET"),
		endpoint:        firstEnv(lookupEnv, "LOGVAULT_S3_ENDPOINT", "LOGVAULT_MINIO_ENDPOINT"),
		accessKeyID:     firstEnv(lookupEnv, "LOGVAULT_S3_ACCESS_KEY", "LOGVAULT_MINIO_ACCESS_KEY", "AWS_ACCESS_KEY_ID"),
		secretAccessKey: firstEnv(lookupEnv, "LOGVAULT_S3_SECRET_KEY", "LOGVAULT_MINIO_SECRET_KEY", "AWS_SECRET_ACCESS_KEY"),
		sessionToken:    firstEnv(lookupEnv, "LOGVAULT_S3_SESSION_TOKEN", "AWS_SESSION_TOKEN"),
	}
	if cfg.region == "" || cfg.archiveBucket == "" || cfg.stateBucket == "" {
		return config{}, errors.New("LOGVAULT_S3_REGION, LOGVAULT_ARCHIVE_BUCKET, and LOGVAULT_STATE_BUCKET are required")
	}
	if cfg.archiveBucket == cfg.stateBucket {
		return config{}, errors.New("archive and mutable state buckets must be different")
	}
	if (cfg.accessKeyID == "") != (cfg.secretAccessKey == "") {
		return config{}, errors.New("S3 access key and secret key must be configured together")
	}
	return cfg, nil
}

func firstEnv(lookupEnv func(string) (string, bool), names ...string) string {
	for _, name := range names {
		if value, ok := lookupEnv(name); ok && strings.TrimSpace(value) != "" {
			return strings.TrimSpace(value)
		}
	}
	return ""
}

func newStore(ctx context.Context, cfg config, bucket string) (*s3store.Store, error) {
	return s3store.New(ctx, s3store.Config{
		Bucket: bucket, Region: cfg.region, Endpoint: cfg.endpoint,
		AccessKeyID: cfg.accessKeyID, SecretAccessKey: cfg.secretAccessKey,
		SessionToken: cfg.sessionToken, ForcePathStyle: cfg.endpoint != "",
	})
}
