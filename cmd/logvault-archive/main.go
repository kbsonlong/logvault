package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"strconv"
	"strings"
	"time"

	"logvault/internal/archive"
	"logvault/internal/kubelease"
	"logvault/internal/ledgerhttp"
	"logvault/internal/s3store"
	"logvault/internal/vlogs"
)

type config struct {
	partitionDate string
	region        string
	source        string
	snapshotRoot  string
	vlogsURL      string
	vlogsAuthKey  string
	archiveBucket string
	stateBucket   string
	s3Region      string
	s3Endpoint    string
	accessKey     string
	secretKey     string
	sessionToken  string
	kmsKeyID      string
	uploadRate    int64
	retentionDays int
	namespace     string
	leaseHolder   string
	ledgerURL     string
	ledgerToken   string
}

func main() {
	if err := run(os.Args[1:], os.Getenv); err != nil {
		// Errors from network clients may contain request details. Keep process
		// output stable and never print configuration values or raw errors.
		fmt.Fprintln(os.Stderr, "logvault-archive: configuration or archive operation failed")
		os.Exit(1)
	}
}

func run(args []string, getenv func(string) string) error {
	cfg, err := parseConfig(args, getenv)
	if err != nil {
		return err
	}
	ctx := context.Background()
	archiveStore, err := s3store.New(ctx, s3store.Config{
		Bucket: cfg.archiveBucket, Region: cfg.s3Region, Endpoint: cfg.s3Endpoint,
		AccessKeyID: cfg.accessKey, SecretAccessKey: cfg.secretKey,
		SessionToken: cfg.sessionToken, ForcePathStyle: cfg.s3Endpoint != "",
		KMSKeyID: cfg.kmsKeyID, UploadBytesPerSecond: cfg.uploadRate,
	})
	if err != nil {
		return errors.New("configure archive object store")
	}
	stateStore, err := s3store.New(ctx, s3store.Config{
		Bucket: cfg.stateBucket, Region: cfg.s3Region, Endpoint: cfg.s3Endpoint,
		AccessKeyID: cfg.accessKey, SecretAccessKey: cfg.secretKey,
		SessionToken: cfg.sessionToken, ForcePathStyle: cfg.s3Endpoint != "",
	})
	if err != nil {
		return errors.New("configure archive state store")
	}
	source, err := vlogs.NewClient(cfg.vlogsURL, nil, cfg.vlogsAuthKey, cfg.snapshotRoot)
	if err != nil {
		return errors.New("configure VictoriaLogs snapshot source")
	}
	leases, err := kubelease.NewInCluster(kubelease.Config{
		Namespace: cfg.namespace,
		Holder:    cfg.leaseHolder,
	})
	if err != nil {
		return errors.New("configure in-cluster archive lease")
	}
	completeness, err := ledgerhttp.NewVerifier(ledgerhttp.Config{
		Endpoint: cfg.ledgerURL, BearerToken: cfg.ledgerToken,
		HTTPClient: &http.Client{Timeout: 15 * time.Second},
	})
	if err != nil {
		return errors.New("configure completeness ledger")
	}
	service := archive.Service{
		Config: archive.Config{
			Region: cfg.region, SourceInstance: cfg.source,
			SnapshotRoot: cfg.snapshotRoot, RetentionDays: cfg.retentionDays,
		},
		Source: source, Objects: archive.S3Objects{Store: archiveStore},
		States: archive.S3StateStore{Store: stateStore}, Leases: leases,
		Completeness: completeness,
	}
	if _, err := service.Archive(ctx, cfg.partitionDate); err != nil {
		return errors.New("archive operation failed")
	}
	return nil
}

func parseConfig(args []string, getenv func(string) string) (config, error) {
	if getenv == nil {
		return config{}, errors.New("environment lookup is required")
	}
	flags := flag.NewFlagSet("logvault-archive", flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	partition := flags.String("partition", "", "partition date in YYYYMMDD format")
	if err := flags.Parse(args); err != nil {
		return config{}, errors.New("invalid command line")
	}
	if flags.NArg() != 0 || !validPartition(*partition) {
		return config{}, errors.New("--partition must be provided as a valid YYYYMMDD date")
	}
	get := func(key string) (string, error) {
		value := strings.TrimSpace(getenv(key))
		if value == "" {
			return "", fmt.Errorf("required setting %s is missing", key)
		}
		return value, nil
	}
	var cfg config
	var err error
	if cfg.region, err = get("LOGVAULT_ARCHIVE_REGION"); err != nil {
		return config{}, err
	}
	if cfg.source, err = get("LOGVAULT_SOURCE_INSTANCE"); err != nil {
		return config{}, err
	}
	if cfg.snapshotRoot, err = get("LOGVAULT_SNAPSHOT_ROOT"); err != nil {
		return config{}, err
	}
	if cfg.vlogsURL, err = get("LOGVAULT_VICTORIALOGS_URL"); err != nil {
		return config{}, err
	}
	cfg.vlogsAuthKey = strings.TrimSpace(getenv("LOGVAULT_VICTORIALOGS_AUTH_KEY"))
	if cfg.archiveBucket, err = get("LOGVAULT_ARCHIVE_BUCKET"); err != nil {
		return config{}, err
	}
	if cfg.stateBucket, err = get("LOGVAULT_STATE_BUCKET"); err != nil {
		return config{}, err
	}
	if cfg.archiveBucket == cfg.stateBucket {
		return config{}, errors.New("archive and state buckets must be different")
	}
	if cfg.s3Region, err = get("LOGVAULT_S3_REGION"); err != nil {
		return config{}, err
	}
	cfg.s3Endpoint = strings.TrimSpace(getenv("LOGVAULT_S3_ENDPOINT"))
	cfg.accessKey = strings.TrimSpace(getenv("LOGVAULT_S3_ACCESS_KEY"))
	cfg.secretKey = strings.TrimSpace(getenv("LOGVAULT_S3_SECRET_KEY"))
	cfg.sessionToken = strings.TrimSpace(getenv("LOGVAULT_S3_SESSION_TOKEN"))
	if (cfg.accessKey == "") != (cfg.secretKey == "") {
		return config{}, errors.New("S3 access key and secret key must be set together")
	}
	cfg.kmsKeyID, err = get("LOGVAULT_S3_KMS_KEY_ID")
	if err != nil {
		return config{}, err
	}
	if raw := strings.TrimSpace(getenv("LOGVAULT_S3_UPLOAD_BYTES_PER_SECOND")); raw != "" {
		cfg.uploadRate, err = strconv.ParseInt(raw, 10, 64)
		if err != nil || cfg.uploadRate <= 0 {
			return config{}, errors.New("S3 upload rate must be a positive integer")
		}
	}
	retentionRaw, err := get("LOGVAULT_RETENTION_DAYS")
	if err != nil {
		return config{}, err
	}
	cfg.retentionDays, err = strconv.Atoi(retentionRaw)
	if err != nil || cfg.retentionDays < 366 {
		return config{}, errors.New("retention days must be an integer of at least 366")
	}
	if cfg.namespace, err = get("LOGVAULT_KUBE_NAMESPACE"); err != nil {
		return config{}, err
	}
	if cfg.leaseHolder, err = get("LOGVAULT_LEASE_HOLDER"); err != nil {
		return config{}, err
	}
	if cfg.ledgerURL, err = get("LOGVAULT_LEDGER_URL"); err != nil {
		return config{}, err
	}
	if cfg.ledgerToken, err = get("LOGVAULT_LEDGER_BEARER_TOKEN"); err != nil {
		return config{}, err
	}
	cfg.partitionDate = *partition
	return cfg, nil
}

func validPartition(value string) bool {
	if len(value) != 8 {
		return false
	}
	parsed, err := time.Parse("20060102", value)
	return err == nil && parsed.Format("20060102") == value
}
