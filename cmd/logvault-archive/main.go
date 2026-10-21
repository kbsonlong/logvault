package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"logvault/internal/alert"
	"logvault/internal/archive"
	"logvault/internal/kubelease"
	"logvault/internal/ledgerhttp"
	"logvault/internal/s3store"
	"logvault/internal/snapshotapi"
	"logvault/internal/vlogs"
)

type config struct {
	partitionDate             string
	schedule                  bool
	startDate                 string
	scheduleRunAt             time.Duration
	retryAttempts             int
	retryBase                 time.Duration
	retryMax                  time.Duration
	region                    string
	source                    string
	snapshotRoot              string
	vlogsURL                  string
	vlogsAuthKey              string
	snapshotAPIURL            string
	snapshotAPIToken          string
	secondarySource           string
	secondarySnapshotRoot     string
	secondaryVlogsURL         string
	secondaryAuthKey          string
	secondarySnapshotAPIURL   string
	secondarySnapshotAPIToken string
	standbyPreferredURL       string
	archiveBucket             string
	stateBucket               string
	s3Region                  string
	s3Endpoint                string
	accessKey                 string
	secretKey                 string
	sessionToken              string
	kmsKeyID                  string
	uploadRate                int64
	localReadRate             int64
	retentionDays             int
	namespace                 string
	leaseHolder               string
	ledgerURL                 string
	ledgerToken               string
	alertWebhook              string
	alertToken                string
	metricsAddr               string
}

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := runWithContext(ctx, os.Args[1:], os.Getenv); err != nil {
		// Errors from network clients may contain request details. Keep process
		// output stable and never print configuration values or raw errors.
		fmt.Fprintln(os.Stderr, "logvault-archive: configuration or archive operation failed")
		os.Exit(1)
	}
}

func run(args []string, getenv func(string) string) error {
	return runWithContext(context.Background(), args, getenv)
}

func runWithContext(ctx context.Context, args []string, getenv func(string) string) error {
	cfg, err := parseConfig(args, getenv)
	if err != nil {
		return err
	}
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
	source, err := newSnapshotSource(cfg.snapshotAPIURL, cfg.snapshotAPIToken, cfg.vlogsURL, cfg.vlogsAuthKey, cfg.snapshotRoot)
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
	var notifier *alert.Webhook
	if cfg.alertWebhook != "" {
		notifier, err = alert.NewWebhook(alert.Config{Endpoint: cfg.alertWebhook, BearerToken: cfg.alertToken})
		if err != nil {
			return errors.New("configure alert webhook")
		}
	}
	service := archive.Service{
		Config: archive.Config{
			Region: cfg.region, SourceInstance: cfg.source,
			SnapshotRoot: cfg.snapshotRoot, RetentionDays: cfg.retentionDays,
			LocalReadBytesPerSecond: cfg.localReadRate,
		},
		Source: source, Objects: archive.S3Objects{Store: archiveStore},
		States: archive.S3StateStore{Store: stateStore}, Leases: leases,
		Completeness: completeness,
	}
	var archiver archive.PartitionArchiver = &service
	if cfg.standbyPreferredURL != "" {
		probe, err := newVictoriaLogsHealthProbe(cfg.standbyPreferredURL, 3*time.Second)
		if err != nil {
			return errors.New("configure preferred VictoriaLogs health check")
		}
		localService := service
		localService.Leases = standbyLeaseManager{leases: leases, preferredHealthy: probe.Healthy}
		archiver = standbyArchiver{local: &localService, preferredHealthy: probe.Healthy}
	} else if cfg.secondarySource != "" {
		secondarySource, err := newSnapshotSource(cfg.secondarySnapshotAPIURL, cfg.secondarySnapshotAPIToken, cfg.secondaryVlogsURL, cfg.secondaryAuthKey, cfg.secondarySnapshotRoot)
		if err != nil {
			return errors.New("configure secondary VictoriaLogs snapshot source")
		}
		secondaryService := archive.Service{
			Config: archive.Config{
				Region: cfg.region, SourceInstance: cfg.secondarySource,
				SnapshotRoot: cfg.secondarySnapshotRoot, RetentionDays: cfg.retentionDays,
				LocalReadBytesPerSecond: cfg.localReadRate,
			},
			Source: secondarySource, Objects: archive.S3Objects{Store: archiveStore},
			States: archive.S3StateStore{Store: stateStore}, Leases: leases,
			Completeness: completeness,
		}
		probe, err := newVictoriaLogsHealthProbe(cfg.vlogsURL, 3*time.Second)
		if err != nil {
			return errors.New("configure primary VictoriaLogs health check")
		}
		archiver = preferredArchiver{primary: &service, secondary: &secondaryService, primaryHealthy: probe.Healthy}
	}
	if cfg.schedule {
		metrics := &archive.SchedulerMetrics{}
		scheduler := archive.Scheduler{
			Archiver: archiver, StartDate: cfg.startDate, RunAt: cfg.scheduleRunAt,
			RetryAttempts: cfg.retryAttempts, RetryBase: cfg.retryBase, RetryMax: cfg.retryMax,
			Metrics: metrics,
			OnFailure: func(partitionDate string, attempts int) {
				fmt.Fprintf(os.Stderr, "logvault-archive: scheduled partition %s failed after %d attempt(s)\n", partitionDate, attempts)
				if notifier != nil {
					if err := notifier.NotifyFailure(ctx, alert.FailureEvent{PartitionDate: partitionDate, Attempts: attempts}); err != nil {
						fmt.Fprintln(os.Stderr, "logvault-archive: alert webhook notification failed")
					}
				}
			},
		}
		return runScheduler(ctx, &scheduler, cfg.metricsAddr)
	}
	if _, err := archiver.Archive(ctx, cfg.partitionDate); err != nil && !errors.Is(err, archive.ErrPreferredSourceHealthy) {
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

func newSnapshotSource(apiURL, apiToken, vlogsURL, authKey, snapshotRoot string) (archive.SnapshotSource, error) {
	if apiURL != "" {
		return snapshotapi.NewClient(apiURL, apiToken, nil)
	}
	return vlogs.NewClient(vlogsURL, nil, authKey, snapshotRoot)
}

func parseConfig(args []string, getenv func(string) string) (config, error) {
	if getenv == nil {
		return config{}, errors.New("environment lookup is required")
	}
	flags := flag.NewFlagSet("logvault-archive", flag.ContinueOnError)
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
	if cfg.schedule {
		if cfg.startDate, err = get("LOGVAULT_ARCHIVE_START_DATE"); err != nil {
			return config{}, err
		}
		if !validPartition(cfg.startDate) {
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
	cfg.snapshotAPIURL = strings.TrimSpace(getenv("LOGVAULT_SIDECAR_API_URL"))
	cfg.snapshotAPIToken = strings.TrimSpace(getenv("LOGVAULT_SIDECAR_BEARER_TOKEN"))
	if cfg.snapshotAPIURL == "" {
		if cfg.snapshotRoot == "" || cfg.vlogsURL == "" {
			return config{}, errors.New("local snapshot mode requires LOGVAULT_SNAPSHOT_ROOT and LOGVAULT_VICTORIALOGS_URL")
		}
		if cfg.snapshotAPIToken != "" {
			return config{}, errors.New("sidecar bearer token requires LOGVAULT_SIDECAR_API_URL")
		}
	} else {
		if cfg.snapshotRoot != "" || cfg.snapshotAPIToken == "" {
			return config{}, errors.New("sidecar API mode requires LOGVAULT_SIDECAR_BEARER_TOKEN and forbids LOGVAULT_SNAPSHOT_ROOT")
		}
		if cfg.vlogsAuthKey != "" {
			return config{}, errors.New("VictoriaLogs auth key belongs in the snapshot sidecar")
		}
		if _, err := snapshotapi.NewClient(cfg.snapshotAPIURL, cfg.snapshotAPIToken, nil); err != nil {
			return config{}, errors.New("invalid snapshot sidecar API configuration")
		}
	}
	cfg.secondarySource = strings.TrimSpace(getenv("LOGVAULT_SECONDARY_SOURCE_INSTANCE"))
	cfg.secondarySnapshotRoot = strings.TrimSpace(getenv("LOGVAULT_SECONDARY_SNAPSHOT_ROOT"))
	cfg.secondaryVlogsURL = strings.TrimSpace(getenv("LOGVAULT_SECONDARY_VICTORIALOGS_URL"))
	cfg.secondaryAuthKey = strings.TrimSpace(getenv("LOGVAULT_SECONDARY_VICTORIALOGS_AUTH_KEY"))
	cfg.secondarySnapshotAPIURL = strings.TrimSpace(getenv("LOGVAULT_SECONDARY_SIDECAR_API_URL"))
	cfg.secondarySnapshotAPIToken = strings.TrimSpace(getenv("LOGVAULT_SECONDARY_SIDECAR_BEARER_TOKEN"))
	cfg.standbyPreferredURL = strings.TrimSpace(getenv("LOGVAULT_ARCHIVE_STANDBY_PREFERRED_URL"))
	secondaryPresent := cfg.secondarySource != "" || cfg.secondarySnapshotRoot != "" || cfg.secondaryVlogsURL != "" || cfg.secondaryAuthKey != "" || cfg.secondarySnapshotAPIURL != "" || cfg.secondarySnapshotAPIToken != ""
	if !secondaryPresent && cfg.secondaryAuthKey != "" {
		return config{}, errors.New("secondary VictoriaLogs auth key requires a configured secondary source")
	}
	if secondaryPresent {
		localSecondary := cfg.secondarySnapshotRoot != "" || cfg.secondaryVlogsURL != "" || cfg.secondaryAuthKey != ""
		remoteSecondary := cfg.secondarySnapshotAPIURL != "" || cfg.secondarySnapshotAPIToken != ""
		if cfg.secondarySource == "" || localSecondary == remoteSecondary {
			return config{}, errors.New("secondary source requires exactly one complete local or sidecar API configuration")
		}
		if localSecondary && (cfg.secondarySnapshotRoot == "" || cfg.secondaryVlogsURL == "") {
			return config{}, errors.New("secondary local source requires snapshot root and VictoriaLogs URL")
		}
		if remoteSecondary {
			if cfg.secondarySnapshotAPIURL == "" || cfg.secondarySnapshotAPIToken == "" || cfg.secondarySnapshotRoot != "" || cfg.secondaryAuthKey != "" {
				return config{}, errors.New("secondary sidecar API mode requires URL and token and forbids local snapshot settings")
			}
			if _, err := snapshotapi.NewClient(cfg.secondarySnapshotAPIURL, cfg.secondarySnapshotAPIToken, nil); err != nil {
				return config{}, errors.New("invalid secondary snapshot sidecar API configuration")
			}
		}
	}
	if secondaryPresent && cfg.vlogsURL == "" {
		return config{}, errors.New("secondary source selection requires LOGVAULT_VICTORIALOGS_URL for the primary health probe")
	}
	if secondaryPresent && cfg.secondarySource == cfg.source {
		return config{}, errors.New("primary and secondary source instances must differ")
	}
	if cfg.standbyPreferredURL != "" && secondaryPresent {
		return config{}, errors.New("standby preferred URL cannot be combined with secondary source settings")
	}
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
	if raw := strings.TrimSpace(getenv("LOGVAULT_ARCHIVE_LOCAL_READ_BYTES_PER_SECOND")); raw != "" {
		cfg.localReadRate, err = strconv.ParseInt(raw, 10, 64)
		if err != nil || cfg.localReadRate < 0 {
			return config{}, errors.New("local archive read rate must be a non-negative integer")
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
