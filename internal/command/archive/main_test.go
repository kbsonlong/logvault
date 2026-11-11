package archivecmd

import (
	"context"
	"net"
	"strings"
	"testing"
	"time"

	"logvault/internal/archive"
)

func testEnv() map[string]string {
	return map[string]string{
		"LOGVAULT_ARCHIVE_REGION":   "us-east-1",
		"LOGVAULT_SOURCE_INSTANCE":  "vl-prod-a",
		"LOGVAULT_SNAPSHOT_ROOT":    "/var/lib/victoria-logs/snapshots",
		"LOGVAULT_VICTORIALOGS_URL": "https://victoria-logs.example",
		"LOGVAULT_ARCHIVE_BUCKET":   "archive-bucket",
		"LOGVAULT_STATE_BUCKET":     "state-bucket",
		"LOGVAULT_S3_REGION":        "us-east-1",
		"LOGVAULT_S3_KMS_KEY_ID":    "arn:aws:kms:us-east-1:123456789012:key/key-id",
		"LOGVAULT_RETENTION_DAYS":   "400",
		"LOGVAULT_KUBE_NAMESPACE":   "logvault",
		"LOGVAULT_LEASE_HOLDER":     "archive-worker-0",
	}
}

func parseWithEnv(values map[string]string, args ...string) (config, error) {
	return parseConfig(args, func(key string) string { return values[key] })
}

func TestParseConfigRequiresValidPartitionAndAllRequiredSettings(t *testing.T) {
	values := testEnv()
	cfg, err := parseWithEnv(values, "--partition", "20240229")
	if err != nil {
		t.Fatalf("parse valid config: %v", err)
	}
	if cfg.partitionDate != "20240229" || cfg.retentionDays != 400 || cfg.archiveBucket != "archive-bucket" {
		t.Fatalf("unexpected parsed config: %+v", cfg)
	}

	for _, args := range [][]string{
		{}, {"--partition", "20230229"}, {"--partition", "2024011"},
		{"--partition", "20240101", "unexpected"}, {"--unknown", "x"},
	} {
		if _, err := parseWithEnv(values, args...); err == nil {
			t.Errorf("parseConfig(%q) succeeded; expected an error", args)
		}
	}

}

func TestParseConfigArchiveLeaderElection(t *testing.T) {
	env := testEnv()
	env["LOGVAULT_ARCHIVE_START_DATE"] = "20240101"
	env["LOGVAULT_ARCHIVE_LEADER_ELECTION"] = "true"
	cfg, err := parseWithEnv(env, "--schedule")
	if err != nil {
		t.Fatalf("parse leader scheduler config: %v", err)
	}
	if !cfg.leaderElection || !cfg.schedule || cfg.leaderLeaseID != archiveLeaderLeaseID {
		t.Fatalf("unexpected leader scheduler config: %+v", cfg)
	}
	if cfg.topology != "replicated" || cfg.region != "us-east-1" || cfg.source != "vl-prod-a" || cfg.clusterName != "" {
		t.Fatalf("unexpected replicated archive identity: %+v", cfg)
	}
	env["LOGVAULT_ARCHIVE_TOPOLOGY"] = "cluster"
	env["LOGVAULT_ARCHIVE_CLUSTER_NAME"] = "vl-prod"
	env["LOGVAULT_ARCHIVE_STORAGE_ID"] = "vlstorage-1"
	env["POD_NAME"] = "vlstorage-1"
	env["LOGVAULT_ARCHIVE_LEADER_LEASE_ID"] = "logvault-archive-leader"
	cfg, err = parseWithEnv(env, "--schedule")
	if err != nil || cfg.topology != "cluster" || cfg.leaderLeaseID != "logvault-archive-leader-vl-prod-vlstorage-1" || cfg.region != "us-east-1" || cfg.source != "vl-prod-a-vl-prod-vlstorage-1" || cfg.clusterName != "vl-prod" || cfg.storageID != "vlstorage-1" {
		t.Fatalf("parse per-storage archive identity: config=%+v error=%v", cfg, err)
	}

}

func TestParseConfigRejectsUnknownArchiveTopology(t *testing.T) {
	env := testEnv()
	env["LOGVAULT_ARCHIVE_TOPOLOGY"] = "instances"
	if _, err := parseWithEnv(env, "--partition", "20240229"); err == nil || !strings.Contains(err.Error(), "LOGVAULT_ARCHIVE_TOPOLOGY") {
		t.Fatalf("invalid topology error = %v, want topology validation error", err)
	}
}

func TestParseConfigAcceptsStandardAWSRegionWithoutStaticCredentials(t *testing.T) {
	values := testEnv()
	delete(values, "LOGVAULT_S3_REGION")
	values["AWS_REGION"] = "us-west-2"
	delete(values, "LOGVAULT_S3_ACCESS_KEY")
	delete(values, "LOGVAULT_S3_SECRET_KEY")
	cfg, err := parseWithEnv(values, "--partition", "20240229")
	if err != nil {
		t.Fatalf("parse config with AWS_REGION and SDK credential chain: %v", err)
	}
	if cfg.s3Region != "us-west-2" || cfg.accessKey != "" || cfg.secretKey != "" {
		t.Fatalf("unexpected S3 auth configuration: region=%q access key set=%t secret key set=%t", cfg.s3Region, cfg.accessKey != "", cfg.secretKey != "")
	}
}

func TestParseConfigAllowsNoKMSKeyForS3CompatibleLocalStores(t *testing.T) {
	values := testEnv()
	delete(values, "LOGVAULT_S3_KMS_KEY_ID")
	cfg, err := parseWithEnv(values, "--partition", "20240229")
	if err != nil {
		t.Fatalf("parse local S3 config without KMS: %v", err)
	}
	if cfg.kmsKeyID != "" {
		t.Fatalf("KMS key should be empty for local S3-compatible storage, got %q", cfg.kmsKeyID)
	}
}

func TestParseConfigRejectsUnsafeOrIncompleteSettings(t *testing.T) {
	cases := []struct {
		name   string
		change func(map[string]string)
	}{
		{"access key without secret", func(env map[string]string) { env["LOGVAULT_S3_ACCESS_KEY"] = "access" }},
		{"secret without access key", func(env map[string]string) { env["LOGVAULT_S3_SECRET_KEY"] = "super-secret-value" }},
		{"invalid upload rate", func(env map[string]string) { env["LOGVAULT_S3_UPLOAD_BYTES_PER_SECOND"] = "0" }},
		{"invalid local read rate", func(env map[string]string) { env["LOGVAULT_ARCHIVE_LOCAL_READ_BYTES_PER_SECOND"] = "-1" }},
		{"non-integer retention", func(env map[string]string) { env["LOGVAULT_RETENTION_DAYS"] = "365.5" }},
		{"zero retention", func(env map[string]string) { env["LOGVAULT_RETENTION_DAYS"] = "0" }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			env := testEnv()
			tc.change(env)
			_, err := parseWithEnv(env, "--partition", "20240101")
			if err == nil {
				t.Fatal("parseConfig succeeded; expected an error")
			}
			if strings.Contains(err.Error(), "super-secret-value") {
				t.Fatalf("error leaked a secret: %v", err)
			}
		})
	}
}

func TestParseConfigOptionalValues(t *testing.T) {
	env := testEnv()
	env["LOGVAULT_VICTORIALOGS_AUTH_KEY"] = "vl-auth"
	env["LOGVAULT_S3_ENDPOINT"] = "https://s3.example"
	env["LOGVAULT_S3_ACCESS_KEY"] = "access"
	env["LOGVAULT_S3_SECRET_KEY"] = "secret"
	env["LOGVAULT_S3_SESSION_TOKEN"] = "session"
	env["LOGVAULT_S3_UPLOAD_BYTES_PER_SECOND"] = "1048576"
	env["LOGVAULT_ARCHIVE_LOCAL_READ_BYTES_PER_SECOND"] = "2097152"
	cfg, err := parseWithEnv(env, "--partition=20240101")
	if err != nil {
		t.Fatalf("parse valid optional config: %v", err)
	}
	if cfg.vlogsAuthKey != "vl-auth" || cfg.s3Endpoint != "https://s3.example" || cfg.uploadRate != 1048576 || cfg.localReadRate != 2097152 || cfg.sessionToken != "session" {
		t.Fatalf("optional values were not parsed: %+v", cfg)
	}
}

func TestParseConfigArchiveUploadPerformanceOptions(t *testing.T) {
	env := testEnv()
	env["LOGVAULT_ARCHIVE_MULTIPART_THRESHOLD_BYTES"] = "10485760"
	env["LOGVAULT_ARCHIVE_STATE_PERSIST_EVERY_OBJECTS"] = "250"
	cfg, err := parseWithEnv(env, "--partition=20240101")
	if err != nil {
		t.Fatalf("parse archive performance options: %v", err)
	}
	if cfg.multipartThreshold != 10485760 || cfg.statePersistEveryObjects != 250 {
		t.Fatalf("unexpected archive performance options: threshold=%d batch=%d", cfg.multipartThreshold, cfg.statePersistEveryObjects)
	}

	for key, value := range map[string]string{
		"LOGVAULT_ARCHIVE_STATE_PERSIST_EVERY_OBJECTS": "-1",
	} {
		values := testEnv()
		values[key] = value
		if _, err := parseWithEnv(values, "--partition=20240101"); err == nil {
			t.Fatalf("parseConfig accepted invalid %s=%s", key, value)
		}
	}
}

func TestParseConfigObjectLockSwitch(t *testing.T) {
	env := testEnv()
	cfg, err := parseWithEnv(env, "--partition=20240101")
	if err != nil {
		t.Fatalf("parse default object lock setting: %v", err)
	}
	if cfg.objectLockEnabled {
		t.Fatal("Object Lock should be disabled by default for command deployments")
	}
	env["LOGVAULT_S3_OBJECT_LOCK_ENABLED"] = "true"
	cfg, err = parseWithEnv(env, "--partition=20240101")
	if err != nil || !cfg.objectLockEnabled {
		t.Fatalf("parse enabled object lock setting: config=%+v error=%v", cfg, err)
	}
	env["LOGVAULT_S3_OBJECT_LOCK_ENABLED"] = "invalid"
	if _, err := parseWithEnv(env, "--partition=20240101"); err == nil || !strings.Contains(err.Error(), "LOGVAULT_S3_OBJECT_LOCK_ENABLED") {
		t.Fatalf("invalid object lock setting error = %v", err)
	}
}

func TestParseConfigOptionalAlertWebhook(t *testing.T) {
	env := testEnv()
	cfg, err := parseWithEnv(env, "--partition=20240101")
	if err != nil {
		t.Fatalf("parse config without alert webhook: %v", err)
	}
	if cfg.alertWebhook != "" || cfg.alertToken != "" {
		t.Fatalf("alert webhook should be disabled by default: %+v", cfg)
	}

	env["LOGVAULT_ARCHIVE_ALERT_WEBHOOK_URL"] = "https://hooks.example/archive"
	env["LOGVAULT_ARCHIVE_ALERT_BEARER_TOKEN"] = "alert-token"
	cfg, err = parseWithEnv(env, "--partition=20240101")
	if err != nil || cfg.alertWebhook != env["LOGVAULT_ARCHIVE_ALERT_WEBHOOK_URL"] || cfg.alertToken != "alert-token" {
		t.Fatalf("parse alert webhook config: config=%+v error=%v", cfg, err)
	}

	for _, change := range []func(map[string]string){
		func(values map[string]string) {
			values["LOGVAULT_ARCHIVE_ALERT_WEBHOOK_URL"] = "http://hooks.example/archive"
		},
		func(values map[string]string) { values["LOGVAULT_ARCHIVE_ALERT_BEARER_TOKEN"] = "orphan-token" },
	} {
		values := testEnv()
		change(values)
		if _, err := parseWithEnv(values, "--partition=20240101"); err == nil {
			t.Fatal("parseConfig accepted invalid alert webhook configuration")
		}
	}
}

func TestParseConfigScheduleMode(t *testing.T) {
	env := testEnv()
	env["LOGVAULT_ARCHIVE_START_DATE"] = "20261001"
	cfg, err := parseWithEnv(env, "--schedule")
	if err != nil {
		t.Fatalf("parse schedule config: %v", err)
	}
	if !cfg.schedule || cfg.startDate != "20261001" || cfg.scheduleRunAt != 2*time.Hour {
		t.Fatalf("unexpected schedule config: %+v", cfg)
	}
	if cfg.scheduleReferenceLocation == nil || cfg.scheduleReferenceLocation.String() != "UTC" {
		t.Fatalf("default VictoriaLogs timezone = %v, want UTC", cfg.scheduleReferenceLocation)
	}
	if cfg.retryAttempts != 3 || cfg.retryBase != time.Second || cfg.retryMax != time.Minute {
		t.Fatalf("unexpected default retries: attempts=%d base=%s max=%s", cfg.retryAttempts, cfg.retryBase, cfg.retryMax)
	}

	env["LOGVAULT_ARCHIVE_SCHEDULE_UTC"] = "03:15"
	env["LOGVAULT_VICTORIALOGS_TIMEZONE"] = "Asia/Shanghai"
	env["LOGVAULT_ARCHIVE_RETRY_ATTEMPTS"] = "5"
	env["LOGVAULT_ARCHIVE_RETRY_BASE"] = "2s"
	env["LOGVAULT_ARCHIVE_RETRY_MAX"] = "30s"
	cfg, err = parseWithEnv(env, "--schedule")
	if err != nil || cfg.scheduleRunAt != 3*time.Hour+15*time.Minute || cfg.retryAttempts != 5 || cfg.retryBase != 2*time.Second || cfg.retryMax != 30*time.Second || cfg.scheduleReferenceLocation.String() != "Asia/Shanghai" {
		t.Fatalf("parse explicit UTC schedule: config=%+v error=%v", cfg, err)
	}

	for _, tc := range []struct {
		name  string
		setup func(map[string]string) []string
	}{
		{"invalid start date", func(values map[string]string) []string {
			values["LOGVAULT_ARCHIVE_START_DATE"] = "20260230"
			return []string{"--schedule"}
		}},
		{"invalid UTC time", func(values map[string]string) []string {
			values["LOGVAULT_ARCHIVE_START_DATE"] = "20261001"
			values["LOGVAULT_ARCHIVE_SCHEDULE_UTC"] = "2am"
			return []string{"--schedule"}
		}},
		{"invalid VictoriaLogs timezone", func(values map[string]string) []string {
			values["LOGVAULT_ARCHIVE_START_DATE"] = "20261001"
			values["LOGVAULT_VICTORIALOGS_TIMEZONE"] = "Mars/Olympus_Mons"
			return []string{"--schedule"}
		}},
		{"retry max below base", func(values map[string]string) []string {
			values["LOGVAULT_ARCHIVE_START_DATE"] = "20261001"
			values["LOGVAULT_ARCHIVE_RETRY_BASE"] = "2m"
			values["LOGVAULT_ARCHIVE_RETRY_MAX"] = "1m"
			return []string{"--schedule"}
		}},
		{"both modes", func(values map[string]string) []string {
			values["LOGVAULT_ARCHIVE_START_DATE"] = "20261001"
			return []string{"--schedule", "--partition", "20261001"}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			values := testEnv()
			args := tc.setup(values)
			if _, err := parseWithEnv(values, args...); err == nil {
				t.Fatal("parseConfig succeeded; expected an error")
			}
		})
	}
}

func TestParseConfigOptionalMetricsEndpoint(t *testing.T) {
	env := testEnv()
	env["LOGVAULT_ARCHIVE_START_DATE"] = "20261001"
	cfg, err := parseWithEnv(env, "--schedule")
	if err != nil || cfg.metricsAddr != "" {
		t.Fatalf("metrics should be disabled by default: config=%+v error=%v", cfg, err)
	}

	env["LOGVAULT_ARCHIVE_METRICS_ADDR"] = "127.0.0.1:9464"
	cfg, err = parseWithEnv(env, "--schedule")
	if err != nil || cfg.metricsAddr != "127.0.0.1:9464" {
		t.Fatalf("parse metrics address: config=%+v error=%v", cfg, err)
	}

	for _, address := range []string{"9464", "127.0.0.1:0", "127.0.0.1:65536", "[::1]:bad"} {
		env := testEnv()
		env["LOGVAULT_ARCHIVE_START_DATE"] = "20261001"
		env["LOGVAULT_ARCHIVE_METRICS_ADDR"] = address
		if _, err := parseWithEnv(env, "--schedule"); err == nil {
			t.Errorf("parseConfig accepted invalid metrics address %q", address)
		}
	}

	env = testEnv()
	env["LOGVAULT_ARCHIVE_METRICS_ADDR"] = "127.0.0.1:9464"
	if _, err := parseWithEnv(env, "--partition=20261001"); err == nil || !strings.Contains(err.Error(), "requires --schedule") {
		t.Fatalf("one-shot mode accepted scheduler metrics endpoint: %v", err)
	}
}

func TestRunSchedulerFailsWhenMetricsAddressIsUnavailable(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()

	err = runScheduler(context.Background(), &archive.Scheduler{}, listener.Addr().String())
	if err == nil || err.Error() != "start archive metrics listener" {
		t.Fatalf("runScheduler error = %v, want generic listener startup error", err)
	}
}

func TestRunSchedulerClosesMetricsListenerOnCancellation(t *testing.T) {
	reservation, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	address := reservation.Addr().String()
	if err := reservation.Close(); err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	scheduler := &archive.Scheduler{
		Archiver:      metricsTestArchiver{},
		StartDate:     "20990101",
		RunAt:         2 * time.Hour,
		RetryAttempts: 1,
		RetryBase:     time.Second,
		RetryMax:      time.Second,
	}
	if err := runScheduler(ctx, scheduler, address); err != nil {
		t.Fatalf("runScheduler returned on cancellation: %v", err)
	}
	listener, err := net.Listen("tcp", address)
	if err != nil {
		t.Fatalf("metrics listener remained open after scheduler shutdown: %v", err)
	}
	_ = listener.Close()
}

type metricsTestArchiver struct{}

func (metricsTestArchiver) Archive(context.Context, string) (archive.State, error) {
	return archive.State{Status: archive.StatusCommitted}, nil
}
