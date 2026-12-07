package archivecmd

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"
	_ "time/tzdata"

	"logvault/internal/alert"
	"logvault/internal/archive"
	"logvault/internal/kubelease"
	"logvault/internal/s3store"
	"logvault/internal/vlogs"
)

type config struct {
	encryptionKey             []byte
	partitionDate             string
	schedule                  bool
	startDate                 string
	scheduleRunAt             time.Duration
	scheduleReferenceLocation *time.Location
	retryAttempts             int
	retryBase                 time.Duration
	retryMax                  time.Duration
	region                    string
	clusterName               string
	storageID                 string
	source                    string
	snapshotRoot              string
	vlogsURL                  string
	vlogsAuthKey              string
	archiveBucket             string
	stateBucket               string
	s3Region                  string
	s3Endpoint                string
	accessKey                 string
	secretKey                 string
	sessionToken              string
	kmsKeyID                  string
	objectLockEnabled         bool
	uploadRate                int64
	localReadRate             int64
	multipartThreshold        int64
	packSmallFilesBelow       int64
	packTargetSize            int64
	retentionDays             int
	topology                  string
	namespace                 string
	leaseHolder               string
	leaderLeaseID             string
	alertWebhook              string
	alertToken                string
	metricsAddr               string
	leaderElection            bool
}

// Run executes the archive subcommand with the caller's cancellation context.
func Run(ctx context.Context, args []string, getenv func(string) string) error {
	return runWithContext(ctx, args, getenv)
}

// Validate checks the configuration for an archive invocation without starting
// the scheduler or changing any archive state.
func Validate(args []string, getenv func(string) string) error {
	_, err := parseConfig(args, getenv)
	return err
}

func run(args []string, getenv func(string) string) error {
	return runWithContext(context.Background(), args, getenv)
}

func runWithContext(ctx context.Context, args []string, getenv func(string) string) error {
	cfg, err := parseConfig(args, getenv)
	if err != nil {
		return err
	}
	if cfg.schedule {
		log.Printf("logvault archive: topology=%s region=%s source_instance=%s", cfg.topology, cfg.region, cfg.source)
	}
	archiveStore, err := s3store.New(ctx, s3store.Config{
		Bucket: cfg.archiveBucket, Region: cfg.s3Region, Endpoint: cfg.s3Endpoint,
		AccessKeyID: cfg.accessKey, SecretAccessKey: cfg.secretKey,
		SessionToken: cfg.sessionToken, ForcePathStyle: cfg.s3Endpoint != "",
		KMSKeyID: cfg.kmsKeyID, UploadBytesPerSecond: cfg.uploadRate,
		ObjectLockEnabled: &cfg.objectLockEnabled,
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
	var notifier *alert.Webhook
	if cfg.alertWebhook != "" {
		notifier, err = alert.NewWebhook(alert.Config{Endpoint: cfg.alertWebhook, BearerToken: cfg.alertToken})
		if err != nil {
			return errors.New("configure alert webhook")
		}
	}
	service := archive.Service{
		Config: archive.Config{
			EncryptionKey: cfg.encryptionKey,
			Region:        cfg.region, ClusterName: cfg.clusterName, StorageID: cfg.storageID, SourceInstance: cfg.source,
			SnapshotRoot: cfg.snapshotRoot, RetentionDays: cfg.retentionDays,
			MultipartThreshold:  cfg.multipartThreshold,
			PackSmallFilesBelow: cfg.packSmallFilesBelow, PackTargetSize: cfg.packTargetSize,
			LocalReadBytesPerSecond: cfg.localReadRate,
		},
		Source: source, Objects: archive.S3Objects{Store: archiveStore},
		States: archive.S3StateStore{Store: stateStore}, Leases: leases,
	}
	var archiver archive.PartitionArchiver = &service
	if cfg.schedule {
		metrics := &archive.SchedulerMetrics{}
		scheduler := archive.Scheduler{
			Archiver: archiver, Partitions: source, StartDate: cfg.startDate, RunAt: cfg.scheduleRunAt,
			ScheduleLocation: cfg.scheduleReferenceLocation,
			RetryAttempts:    cfg.retryAttempts, RetryBase: cfg.retryBase, RetryMax: cfg.retryMax,
			Metrics: metrics,
			OnScheduleWarning: func(utcRun, referenceRun time.Time) {
				fmt.Fprintf(os.Stderr, "logvault archive: WARN scheduled run crosses UTC date boundary: schedule_utc=%s utc_date=%s victorialogs_timezone=%s victorialogs_date=%s; confirm timezone and late-arrival policy\n",
					utcRun.Format(time.RFC3339), utcRun.Format("20060102"), referenceRun.Location().String(), referenceRun.Format("20060102"))
			},
			OnPartitionListError: func(err error) {
				log.Printf("logvault archive: failed to list VictoriaLogs partitions: %v", err)
			},
			OnPartitionComplete: func(partitionDate string, state archive.State) {
				attemptID, manifestKey := "", ""
				if state.Committed != nil {
					attemptID = state.Committed.AttemptID
					manifestKey = state.Committed.Manifest.Key
				}
				log.Printf("logvault archive: scheduled partition %s status=%s generation=%d attempt=%s cleanup_status=%s manifest=%s",
					partitionDate, state.Status, state.CommittedGeneration, attemptID, state.CleanupStatus, manifestKey)
			},
			OnFailure: func(partitionDate string, attempts int, cause error) {
				fmt.Fprintf(os.Stderr, "logvault archive: scheduled partition %s failed after %d attempt(s): %v\n", partitionDate, attempts, cause)
				if notifier != nil {
					if err := notifier.NotifyFailure(ctx, alert.FailureEvent{PartitionDate: partitionDate, Attempts: attempts}); err != nil {
						fmt.Fprintln(os.Stderr, "logvault archive: alert webhook notification failed")
					}
				}
			},
		}
		if cfg.leaderElection {
			probe, err := newVictoriaLogsHealthProbe(cfg.vlogsURL, 3*time.Second)
			if err != nil {
				return errors.New("configure local VictoriaLogs health check")
			}
			return runLeaderScheduler(ctx, leases, probe, &scheduler, cfg.leaderLeaseID, cfg.metricsAddr)
		}
		return runScheduler(ctx, &scheduler, cfg.metricsAddr)
	}
	if _, err := archiver.Archive(ctx, cfg.partitionDate); err != nil {
		return errors.New("archive operation failed")
	}
	return nil
}

func runScheduler(ctx context.Context, scheduler *archive.Scheduler, metricsAddr string) error {
	if metricsAddr == "" {
		return scheduler.Run(ctx)
	}
	listener, err := net.Listen("tcp", metricsAddr)
	if err != nil {
		return errors.New("start archive metrics listener")
	}
	mux := http.NewServeMux()
	mux.Handle("/metrics", scheduler.Metrics)
	server := &http.Server{Handler: mux, ReadHeaderTimeout: 5 * time.Second}
	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	serveReady := make(chan struct{})
	serveDone := make(chan error, 1)
	go func() {
		err := server.Serve(&readyHTTPListener{Listener: listener, ready: serveReady})
		if err != nil && !errors.Is(err, http.ErrServerClosed) {
			cancel()
		}
		serveDone <- err
	}()
	select {
	case <-serveReady:
	case <-serveDone:
		return errors.New("start archive metrics listener")
	}

	runErr := scheduler.Run(runCtx)
	cancel()
	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer shutdownCancel()
	if err := server.Shutdown(shutdownCtx); err != nil {
		_ = server.Close()
		<-serveDone
		return errors.New("stop archive metrics listener")
	}
	if serveErr := <-serveDone; serveErr != nil && !errors.Is(serveErr, http.ErrServerClosed) {
		return errors.New("archive metrics listener failed")
	}
	return runErr
}

type readyHTTPListener struct {
	net.Listener
	ready chan struct{}
	once  sync.Once
}

func (l *readyHTTPListener) Accept() (net.Conn, error) {
	l.once.Do(func() { close(l.ready) })
	return l.Listener.Accept()
}

func parseConfig(args []string, getenv func(string) string) (config, error) {
	if getenv == nil {
		return config{}, errors.New("environment lookup is required")
	}
	flags := flag.NewFlagSet("logvault archive", flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	partition := flags.String("partition", "", "partition date in YYYYMMDD format")
	schedule := flags.Bool("schedule", false, "run a daily UTC catch-up scheduler")
	if err := flags.Parse(args); err != nil {
		return config{}, errors.New("invalid command line")
	}
	if flags.NArg() != 0 || (*schedule && *partition != "") || (!*schedule && !validPartition(*partition)) {
		return config{}, errors.New("provide either --partition YYYYMMDD or --schedule")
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
	cfg.encryptionKey, err = archive.LoadEncryptionKey(strings.TrimSpace(getenv("LOGVAULT_ENCRYPTION_KEY_FILE")))
	if err != nil {
		return config{}, err
	}
	cfg.retryAttempts, cfg.retryBase, cfg.retryMax = 3, time.Second, time.Minute
	if raw := strings.TrimSpace(getenv("LOGVAULT_ARCHIVE_RETRY_ATTEMPTS")); raw != "" {
		cfg.retryAttempts, err = strconv.Atoi(raw)
		if err != nil || cfg.retryAttempts < 1 {
			return config{}, errors.New("LOGVAULT_ARCHIVE_RETRY_ATTEMPTS must be a positive integer")
		}
	}
	if raw := strings.TrimSpace(getenv("LOGVAULT_ARCHIVE_RETRY_BASE")); raw != "" {
		cfg.retryBase, err = time.ParseDuration(raw)
		if err != nil || cfg.retryBase <= 0 {
			return config{}, errors.New("LOGVAULT_ARCHIVE_RETRY_BASE must be a positive duration")
		}
	}
	if raw := strings.TrimSpace(getenv("LOGVAULT_ARCHIVE_RETRY_MAX")); raw != "" {
		cfg.retryMax, err = time.ParseDuration(raw)
		if err != nil || cfg.retryMax <= 0 {
			return config{}, errors.New("LOGVAULT_ARCHIVE_RETRY_MAX must be a positive duration")
		}
	}
	if cfg.retryMax < cfg.retryBase {
		return config{}, errors.New("LOGVAULT_ARCHIVE_RETRY_MAX must be at least LOGVAULT_ARCHIVE_RETRY_BASE")
	}
	cfg.schedule = *schedule
	cfg.topology = strings.TrimSpace(getenv("LOGVAULT_ARCHIVE_TOPOLOGY"))
	if cfg.topology == "" {
		cfg.topology = "replicated"
	}
	if cfg.topology != "cluster" && cfg.topology != "replicated" {
		return config{}, errors.New("LOGVAULT_ARCHIVE_TOPOLOGY must be cluster or replicated")
	}
	rawLeaderElection := strings.TrimSpace(getenv("LOGVAULT_ARCHIVE_LEADER_ELECTION"))
	if rawLeaderElection != "" {
		cfg.leaderElection, err = strconv.ParseBool(rawLeaderElection)
		if err != nil {
			return config{}, errors.New("LOGVAULT_ARCHIVE_LEADER_ELECTION must be true or false")
		}
	}
	if cfg.leaderElection && !cfg.schedule {
		return config{}, errors.New("archive leader election requires --schedule")
	}
	if cfg.schedule {
		cfg.startDate = strings.TrimSpace(getenv("LOGVAULT_ARCHIVE_START_DATE"))
		if cfg.startDate != "" && !validPartition(cfg.startDate) {
			return config{}, errors.New("LOGVAULT_ARCHIVE_START_DATE must be a valid UTC YYYYMMDD date")
		}
		scheduleAt := strings.TrimSpace(getenv("LOGVAULT_ARCHIVE_SCHEDULE_UTC"))
		if scheduleAt == "" {
			scheduleAt = "02:00"
		}
		parsedScheduleAt, parseErr := time.Parse("15:04", scheduleAt)
		if parseErr != nil {
			return config{}, errors.New("LOGVAULT_ARCHIVE_SCHEDULE_UTC must use HH:MM UTC")
		}
		cfg.scheduleRunAt = time.Duration(parsedScheduleAt.Hour())*time.Hour + time.Duration(parsedScheduleAt.Minute())*time.Minute
		referenceTimezone := strings.TrimSpace(getenv("LOGVAULT_VICTORIALOGS_TIMEZONE"))
		if referenceTimezone == "" {
			referenceTimezone = "UTC"
		}
		cfg.scheduleReferenceLocation, err = time.LoadLocation(referenceTimezone)
		if err != nil {
			return config{}, errors.New("LOGVAULT_VICTORIALOGS_TIMEZONE must be a valid IANA timezone")
		}
	}
	if cfg.region, err = get("LOGVAULT_ARCHIVE_REGION"); err != nil {
		return config{}, err
	}
	if cfg.source, err = get("LOGVAULT_SOURCE_INSTANCE"); err != nil {
		return config{}, err
	}
	cfg.snapshotRoot = strings.TrimSpace(getenv("LOGVAULT_SNAPSHOT_ROOT"))
	cfg.vlogsURL = strings.TrimSpace(getenv("LOGVAULT_VICTORIALOGS_URL"))
	cfg.vlogsAuthKey = strings.TrimSpace(getenv("LOGVAULT_VICTORIALOGS_AUTH_KEY"))
	if cfg.snapshotRoot == "" || cfg.vlogsURL == "" {
		return config{}, errors.New("local snapshot source requires LOGVAULT_SNAPSHOT_ROOT and LOGVAULT_VICTORIALOGS_URL")
	}
	if cfg.archiveBucket, err = get("LOGVAULT_ARCHIVE_BUCKET"); err != nil {
		return config{}, err
	}
	if cfg.stateBucket, err = get("LOGVAULT_STATE_BUCKET"); err != nil {
		return config{}, err
	}
	cfg.s3Region = strings.TrimSpace(getenv("LOGVAULT_S3_REGION"))
	if cfg.s3Region == "" {
		cfg.s3Region = strings.TrimSpace(getenv("AWS_REGION"))
	}
	if cfg.s3Region == "" {
		return config{}, errors.New("LOGVAULT_S3_REGION or AWS_REGION is required")
	}
	cfg.s3Endpoint = strings.TrimSpace(getenv("LOGVAULT_S3_ENDPOINT"))
	cfg.accessKey = strings.TrimSpace(getenv("LOGVAULT_S3_ACCESS_KEY"))
	cfg.secretKey = strings.TrimSpace(getenv("LOGVAULT_S3_SECRET_KEY"))
	cfg.sessionToken = strings.TrimSpace(getenv("LOGVAULT_S3_SESSION_TOKEN"))
	if (cfg.accessKey == "") != (cfg.secretKey == "") {
		return config{}, errors.New("S3 access key and secret key must be set together")
	}
	cfg.kmsKeyID = strings.TrimSpace(getenv("LOGVAULT_S3_KMS_KEY_ID"))
	cfg.objectLockEnabled = false
	if raw := strings.TrimSpace(getenv("LOGVAULT_S3_OBJECT_LOCK_ENABLED")); raw != "" {
		cfg.objectLockEnabled, err = strconv.ParseBool(raw)
		if err != nil {
			return config{}, errors.New("LOGVAULT_S3_OBJECT_LOCK_ENABLED must be true or false")
		}
	}
	if raw := strings.TrimSpace(getenv("LOGVAULT_S3_UPLOAD_BYTES_PER_SECOND")); raw != "" {
		cfg.uploadRate, err = strconv.ParseInt(raw, 10, 64)
		if err != nil || cfg.uploadRate <= 0 {
			return config{}, errors.New("S3 upload rate must be a positive integer")
		}
	}
	if raw := strings.TrimSpace(getenv("LOGVAULT_ARCHIVE_LOCAL_READ_BYTES_PER_SECOND")); raw != "" {
		cfg.localReadRate, err = strconv.ParseInt(raw, 10, 64)
		if err != nil || cfg.localReadRate < 0 {
			return config{}, errors.New("local archive read rate must be a non-negative integer")
		}
	}
	if raw := strings.TrimSpace(getenv("LOGVAULT_ARCHIVE_MULTIPART_THRESHOLD_BYTES")); raw != "" {
		cfg.multipartThreshold, err = strconv.ParseInt(raw, 10, 64)
		if err != nil || cfg.multipartThreshold < 0 {
			return config{}, errors.New("multipart threshold must be a non-negative integer")
		}
	}
	if raw := strings.TrimSpace(getenv("LOGVAULT_ARCHIVE_PACK_SMALL_FILES_BELOW_BYTES")); raw != "" {
		cfg.packSmallFilesBelow, err = strconv.ParseInt(raw, 10, 64)
		if err != nil || cfg.packSmallFilesBelow < 0 {
			return config{}, errors.New("pack small-files threshold must be a non-negative integer")
		}
	}
	if raw := strings.TrimSpace(getenv("LOGVAULT_ARCHIVE_PACK_TARGET_SIZE_BYTES")); raw != "" {
		cfg.packTargetSize, err = strconv.ParseInt(raw, 10, 64)
		if err != nil || cfg.packTargetSize < 1 {
			return config{}, errors.New("pack target size must be a positive integer")
		}
	}
	retentionRaw, err := get("LOGVAULT_RETENTION_DAYS")
	if err != nil {
		return config{}, err
	}
	cfg.retentionDays, err = strconv.Atoi(retentionRaw)
	if err != nil || cfg.retentionDays < 1 {
		return config{}, errors.New("retention days must be a positive integer")
	}
	cfg.namespace = strings.TrimSpace(getenv("POD_NAMESPACE"))
	if cfg.namespace == "" {
		cfg.namespace = strings.TrimSpace(getenv("LOGVAULT_KUBE_NAMESPACE"))
	}
	if cfg.namespace == "" {
		return config{}, errors.New("required setting POD_NAMESPACE or LOGVAULT_KUBE_NAMESPACE is missing")
	}
	cfg.leaseHolder = strings.TrimSpace(getenv("POD_NAME"))
	if cfg.leaseHolder == "" {
		cfg.leaseHolder = strings.TrimSpace(getenv("LOGVAULT_LEASE_HOLDER"))
	}
	if cfg.leaseHolder == "" {
		return config{}, errors.New("required setting POD_NAME or LOGVAULT_LEASE_HOLDER is missing")
	}
	cfg.leaderLeaseID = strings.TrimSpace(getenv("LOGVAULT_ARCHIVE_LEADER_LEASE_ID"))
	if cfg.leaderLeaseID == "" {
		cfg.leaderLeaseID = archiveLeaderLeaseID
	}
	if cfg.topology == "cluster" {
		cfg.clusterName = strings.TrimSpace(getenv("LOGVAULT_ARCHIVE_CLUSTER_NAME"))
		cfg.storageID = strings.TrimSpace(getenv("LOGVAULT_ARCHIVE_STORAGE_ID"))
		if cfg.storageID == "" {
			cfg.storageID = cfg.leaseHolder
		}
		if cfg.clusterName == "" || cfg.storageID == "" {
			return config{}, errors.New("cluster topology requires LOGVAULT_ARCHIVE_CLUSTER_NAME and POD_NAME or LOGVAULT_ARCHIVE_STORAGE_ID")
		}
		identityID := withIdentitySuffix(cfg.clusterName, cfg.storageID)
		cfg.source = withIdentitySuffix(cfg.source, identityID)
		cfg.leaderLeaseID = withIdentitySuffix(cfg.leaderLeaseID, identityID)
	}
	cfg.alertWebhook = strings.TrimSpace(getenv("LOGVAULT_ARCHIVE_ALERT_WEBHOOK_URL"))
	cfg.alertToken = strings.TrimSpace(getenv("LOGVAULT_ARCHIVE_ALERT_BEARER_TOKEN"))
	if cfg.alertWebhook == "" && cfg.alertToken != "" {
		return config{}, errors.New("alert webhook bearer token requires an alert webhook URL")
	}
	if cfg.alertWebhook != "" {
		if _, err := alert.NewWebhook(alert.Config{Endpoint: cfg.alertWebhook, BearerToken: cfg.alertToken}); err != nil {
			return config{}, errors.New("invalid alert webhook configuration")
		}
	}
	cfg.metricsAddr = strings.TrimSpace(getenv("LOGVAULT_ARCHIVE_METRICS_ADDR"))
	if cfg.metricsAddr != "" {
		if !*schedule {
			return config{}, errors.New("archive metrics endpoint requires --schedule")
		}
		if err := validateMetricsAddress(cfg.metricsAddr); err != nil {
			return config{}, errors.New("invalid archive metrics address")
		}
	}
	cfg.partitionDate = *partition
	return cfg, nil
}

func withIdentitySuffix(value, identity string) string {
	return strings.TrimRight(value, "-") + "-" + identity
}

func validateMetricsAddress(address string) error {
	_, rawPort, err := net.SplitHostPort(address)
	if err != nil {
		return err
	}
	port, err := strconv.Atoi(rawPort)
	if err != nil || port < 1 || port > 65535 {
		return errors.New("metrics port must be between 1 and 65535")
	}
	return nil
}

func validPartition(value string) bool {
	if len(value) != 8 {
		return false
	}
	parsed, err := time.Parse("20060102", value)
	return err == nil && parsed.Format("20060102") == value
}
