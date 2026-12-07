package restorecmd

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"strconv"
	"strings"

	"logvault/internal/archive"
	"logvault/internal/s3store"
)

type config struct {
	encryptionKey     []byte
	region            string
	archiveBucket     string
	stateBucket       string
	endpoint          string
	accessKeyID       string
	secretAccessKey   string
	sessionToken      string
	objectLockEnabled bool
}

// Run executes the verified archive restore command.
func Run(ctx context.Context, args []string, lookupEnv func(string) (string, bool), output io.Writer) error {
	return run(ctx, args, lookupEnv, output)
}

func run(ctx context.Context, args []string, lookupEnv func(string) (string, bool), output io.Writer) error {
	flags := flag.NewFlagSet("logvault restore", flag.ContinueOnError)
	flags.SetOutput(output)
	flags.Usage = func() {
		fmt.Fprintln(output, "usage: logvault restore (--partition <partition-id> --destination <new-directory> | --region <region> --from-date <date> --to-date <date> --storage-data-path <path> [--cluster-name <name> --storage-id <id>])")
		flags.PrintDefaults()
	}
	partition := flags.String("partition", "", "authoritative partition ID printed in the archive manifest/state")
	destination := flags.String("destination", "", "new directory for the verified snapshot files")
	region := flags.String("region", "", "archive region used in partition identity")
	fromDate := flags.String("from-date", "", "first UTC partition date to restore, inclusive (eight digits)")
	toDate := flags.String("to-date", "", "last UTC partition date to restore, inclusive (eight digits)")
	storageDataPath := flags.String("storage-data-path", "", "VictoriaLogs storageDataPath; its partitions directory must be empty")
	clusterName := flags.String("cluster-name", "", "optional VictoriaLogs cluster name for cluster-topology archives")
	storageID := flags.String("storage-id", "", "optional VictoriaLogs storage ID for cluster-topology archives")
	if err := flags.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return fmt.Errorf("parse arguments: %w", err)
	}
	if flags.NArg() != 0 {
		return errors.New("unexpected positional arguments")
	}
	legacyMode := strings.TrimSpace(*partition) != "" || strings.TrimSpace(*destination) != ""
	rangeMode := strings.TrimSpace(*region) != "" || strings.TrimSpace(*fromDate) != "" ||
		strings.TrimSpace(*toDate) != "" || strings.TrimSpace(*storageDataPath) != "" ||
		strings.TrimSpace(*clusterName) != "" || strings.TrimSpace(*storageID) != ""
	if legacyMode == rangeMode {
		return errors.New("usage: choose either --partition with --destination, or --region with --from-date, --to-date, and --storage-data-path")
	}
	if legacyMode && (strings.TrimSpace(*partition) == "" || strings.TrimSpace(*destination) == "") {
		return errors.New("--partition and --destination must be used together")
	}
	if rangeMode && (strings.TrimSpace(*region) == "" || strings.TrimSpace(*fromDate) == "" ||
		strings.TrimSpace(*toDate) == "" || strings.TrimSpace(*storageDataPath) == "") {
		return errors.New("date-range restore requires --region, --from-date, --to-date, and --storage-data-path")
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
	states := archive.S3StateStore{Store: stateStore}
	objects := archive.S3Objects{Store: archiveStore}
	if legacyMode {
		manifest, err := archive.DownloadCommittedArchive(ctx, states, objects, strings.TrimSpace(*partition), strings.TrimSpace(*destination), cfg.encryptionKey)
		if err != nil {
			return fmt.Errorf("download committed archive: %w", err)
		}
		_, err = fmt.Fprintf(output, "verified partition=%s generation=%d files=%d destination=%s\n", manifest.PartitionID, manifest.ArchiveGeneration, manifest.FileCount, *destination)
		return err
	}
	manifests, err := archive.RestoreCommittedDateRange(ctx, states, objects,
		strings.TrimSpace(*region), strings.TrimSpace(*clusterName), strings.TrimSpace(*storageID),
		strings.TrimSpace(*fromDate), strings.TrimSpace(*toDate), strings.TrimSpace(*storageDataPath), cfg.encryptionKey)
	if err != nil {
		return fmt.Errorf("restore committed date range: %w", err)
	}
	for _, manifest := range manifests {
		if _, err := fmt.Fprintf(output, "restored partition=%s generation=%d files=%d destination=%s\n", manifest.PartitionID, manifest.ArchiveGeneration, manifest.FileCount, *storageDataPath); err != nil {
			return err
		}
	}
	return nil
}

func loadConfig(lookupEnv func(string) (string, bool)) (config, error) {
	if lookupEnv == nil {
		return config{}, errors.New("environment lookup is required")
	}
	cfg := config{
		region:            firstEnv(lookupEnv, "LOGVAULT_S3_REGION", "LOGVAULT_MINIO_REGION", "AWS_REGION"),
		archiveBucket:     firstEnv(lookupEnv, "LOGVAULT_ARCHIVE_BUCKET", "LOGVAULT_MINIO_BUCKET"),
		stateBucket:       firstEnv(lookupEnv, "LOGVAULT_STATE_BUCKET", "LOGVAULT_MINIO_STATE_BUCKET"),
		endpoint:          firstEnv(lookupEnv, "LOGVAULT_S3_ENDPOINT", "LOGVAULT_MINIO_ENDPOINT"),
		accessKeyID:       firstEnv(lookupEnv, "LOGVAULT_S3_ACCESS_KEY", "LOGVAULT_MINIO_ACCESS_KEY", "AWS_ACCESS_KEY_ID"),
		secretAccessKey:   firstEnv(lookupEnv, "LOGVAULT_S3_SECRET_KEY", "LOGVAULT_MINIO_SECRET_KEY", "AWS_SECRET_ACCESS_KEY"),
		sessionToken:      firstEnv(lookupEnv, "LOGVAULT_S3_SESSION_TOKEN", "AWS_SESSION_TOKEN"),
		objectLockEnabled: false,
	}
	var err error
	cfg.encryptionKey, err = archive.LoadEncryptionKey(firstEnv(lookupEnv, "LOGVAULT_ENCRYPTION_KEY_FILE"))
	if err != nil {
		return config{}, err
	}
	if cfg.region == "" || cfg.archiveBucket == "" || cfg.stateBucket == "" {
		return config{}, errors.New("LOGVAULT_S3_REGION, LOGVAULT_ARCHIVE_BUCKET, and LOGVAULT_STATE_BUCKET are required")
	}
	if (cfg.accessKeyID == "") != (cfg.secretAccessKey == "") {
		return config{}, errors.New("S3 access key and secret key must be configured together")
	}
	if raw := firstEnv(lookupEnv, "LOGVAULT_S3_OBJECT_LOCK_ENABLED"); raw != "" {
		value, err := strconv.ParseBool(raw)
		if err != nil {
			return config{}, errors.New("LOGVAULT_S3_OBJECT_LOCK_ENABLED must be true or false")
		}
		cfg.objectLockEnabled = value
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
		ObjectLockEnabled: &cfg.objectLockEnabled,
	})
}
