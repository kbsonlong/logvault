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
		"LOGVAULT_ARCHIVE_REGION":      "us-east-1",
		"LOGVAULT_SOURCE_INSTANCE":     "vl-prod-a",
		"LOGVAULT_SNAPSHOT_ROOT":       "/var/lib/victoria-logs/snapshots",
		"LOGVAULT_VICTORIALOGS_URL":    "https://victoria-logs.example",
		"LOGVAULT_ARCHIVE_BUCKET":      "archive-bucket",
		"LOGVAULT_STATE_BUCKET":        "state-bucket",
		"LOGVAULT_S3_REGION":           "us-east-1",
		"LOGVAULT_S3_KMS_KEY_ID":       "arn:aws:kms:us-east-1:123456789012:key/key-id",
		"LOGVAULT_RETENTION_DAYS":      "400",
		"LOGVAULT_KUBE_NAMESPACE":      "logvault",
		"LOGVAULT_LEASE_HOLDER":        "archive-worker-0",
		"LOGVAULT_LEDGER_URL":          "https://ledger.example",
		"LOGVAULT_LEDGER_BEARER_TOKEN": "secret-ledger-token",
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

	delete(values, "LOGVAULT_LEDGER_URL")
	_, err = parseWithEnv(values, "--partition", "20240101")
	if err == nil || !strings.Contains(err.Error(), "LOGVAULT_LEDGER_URL") {
		t.Fatalf("missing required setting error = %v", err)
	}
}

func TestParseConfigRejectsUnsafeOrIncompleteSettings(t *testing.T) {
	cases := []struct {
		name   string
		change func(map[string]string)
	}{
		{"same buckets", func(env map[string]string) { env["LOGVAULT_STATE_BUCKET"] = env["LOGVAULT_ARCHIVE_BUCKET"] }},
		{"access key without secret", func(env map[string]string) { env["LOGVAULT_S3_ACCESS_KEY"] = "access" }},
		{"secret without access key", func(env map[string]string) { env["LOGVAULT_S3_SECRET_KEY"] = "super-secret-value" }},
		{"invalid upload rate", func(env map[string]string) { env["LOGVAULT_S3_UPLOAD_BYTES_PER_SECOND"] = "0" }},
		{"invalid local read rate", func(env map[string]string) { env["LOGVAULT_ARCHIVE_LOCAL_READ_BYTES_PER_SECOND"] = "-1" }},
		{"non-integer retention", func(env map[string]string) { env["LOGVAULT_RETENTION_DAYS"] = "365.5" }},
		{"short retention", func(env map[string]string) { env["LOGVAULT_RETENTION_DAYS"] = "365" }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			env := testEnv()
			tc.change(env)
			_, err := parseWithEnv(env, "--partition", "20240101")
			if err == nil {
				t.Fatal("parseConfig succeeded; expected an error")
			}
			if strings.Contains(err.Error(), "secret-ledger-token") || strings.Contains(err.Error(), "super-secret-value") {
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

func TestParseConfigUsesRemoteSnapshotSidecar(t *testing.T) {
	env := testEnv()
	delete(env, "LOGVAULT_SNAPSHOT_ROOT")
	delete(env, "LOGVAULT_VICTORIALOGS_URL")
	env["LOGVAULT_SIDECAR_API_URL"] = "http://127.0.0.1:9465"
	env["LOGVAULT_SIDECAR_BEARER_TOKEN"] = "sidecar-token"
	cfg, err := parseWithEnv(env, "--partition=20240101")
	if err != nil {
		t.Fatalf("parse remote sidecar config: %v", err)
	}
	if cfg.snapshotAPIURL != "http://127.0.0.1:9465" || cfg.snapshotAPIToken != "sidecar-token" || cfg.snapshotRoot != "" {
		t.Fatalf("remote sidecar config was not parsed: %+v", cfg)
	}

	for name, change := range map[string]func(map[string]string){
		"missing token":          func(values map[string]string) { delete(values, "LOGVAULT_SIDECAR_BEARER_TOKEN") },
		"mixed local root":       func(values map[string]string) { values["LOGVAULT_SNAPSHOT_ROOT"] = "/snapshots" },
		"non-loopback plaintext": func(values map[string]string) { values["LOGVAULT_SIDECAR_API_URL"] = "http://sidecar.internal:9465" },
	} {
		t.Run(name, func(t *testing.T) {
			values := testEnv()
			delete(values, "LOGVAULT_SNAPSHOT_ROOT")
			delete(values, "LOGVAULT_VICTORIALOGS_URL")
			values["LOGVAULT_SIDECAR_API_URL"] = "http://127.0.0.1:9465"
			values["LOGVAULT_SIDECAR_BEARER_TOKEN"] = "sidecar-token"
			change(values)
			if _, err := parseWithEnv(values, "--partition=20240101"); err == nil {
				t.Fatal("parseConfig accepted invalid remote sidecar configuration")
			}
		})
	}
}

func TestParseConfigSupportsRemoteSecondarySidecar(t *testing.T) {
	env := testEnv()
	env["LOGVAULT_SECONDARY_SOURCE_INSTANCE"] = "vl-prod-b"
	env["LOGVAULT_SECONDARY_SIDECAR_API_URL"] = "https://sidecar-b.example"
	env["LOGVAULT_SECONDARY_SIDECAR_BEARER_TOKEN"] = "sidecar-b-token"
	cfg, err := parseWithEnv(env, "--partition=20240101")
	if err != nil {
		t.Fatalf("parse remote secondary sidecar: %v", err)
	}
	if cfg.secondarySnapshotAPIURL != "https://sidecar-b.example" || cfg.secondarySnapshotAPIToken != "sidecar-b-token" {
		t.Fatalf("remote secondary sidecar config was not parsed: %+v", cfg)
	}

	env["LOGVAULT_SECONDARY_SNAPSHOT_ROOT"] = "/snapshots-b"
	if _, err := parseWithEnv(env, "--partition=20240101"); err == nil {
		t.Fatal("parseConfig accepted mixed secondary local and sidecar modes")
	}
}

func TestParseConfigSupportsRemoteSidecarStandbyWorker(t *testing.T) {
	env := testEnv()
	delete(env, "LOGVAULT_SNAPSHOT_ROOT")
	delete(env, "LOGVAULT_VICTORIALOGS_URL")
	env["LOGVAULT_SIDECAR_API_URL"] = "http://127.0.0.1:9465"
	env["LOGVAULT_SIDECAR_BEARER_TOKEN"] = "sidecar-token"
	env["LOGVAULT_ARCHIVE_STANDBY_PREFERRED_URL"] = "http://victoria-logs-a:9428"
	if _, err := parseWithEnv(env, "--partition=20240101"); err != nil {
		t.Fatalf("parse remote standby sidecar config: %v", err)
	}
}

func TestParseConfigOptionalSecondarySource(t *testing.T) {
	env := testEnv()
	env["LOGVAULT_SECONDARY_SOURCE_INSTANCE"] = "vl-prod-b"
	env["LOGVAULT_SECONDARY_SNAPSHOT_ROOT"] = "/var/lib/victoria-logs-b/snapshots"
	env["LOGVAULT_SECONDARY_VICTORIALOGS_URL"] = "https://victoria-logs-b.example"
	env["LOGVAULT_SECONDARY_VICTORIALOGS_AUTH_KEY"] = "vl-b-auth"
	cfg, err := parseWithEnv(env, "--partition=20240101")
	if err != nil {
		t.Fatalf("parse explicit secondary source: %v", err)
	}
	if cfg.secondarySource != "vl-prod-b" || cfg.secondarySnapshotRoot != "/var/lib/victoria-logs-b/snapshots" || cfg.secondaryVlogsURL != "https://victoria-logs-b.example" || cfg.secondaryAuthKey != "vl-b-auth" {
		t.Fatalf("secondary source config was not parsed: %+v", cfg)
	}

	for _, change := range []func(map[string]string){
		func(values map[string]string) { delete(values, "LOGVAULT_SECONDARY_SNAPSHOT_ROOT") },
		func(values map[string]string) {
			values["LOGVAULT_SECONDARY_SOURCE_INSTANCE"] = values["LOGVAULT_SOURCE_INSTANCE"]
		},
		func(values map[string]string) {
			delete(values, "LOGVAULT_SECONDARY_SOURCE_INSTANCE")
			delete(values, "LOGVAULT_SECONDARY_SNAPSHOT_ROOT")
			delete(values, "LOGVAULT_SECONDARY_VICTORIALOGS_URL")
			values["LOGVAULT_SECONDARY_VICTORIALOGS_AUTH_KEY"] = "orphan-auth"
		},
	} {
		values := testEnv()
		values["LOGVAULT_SECONDARY_SOURCE_INSTANCE"] = "vl-prod-b"
		values["LOGVAULT_SECONDARY_SNAPSHOT_ROOT"] = "/var/lib/victoria-logs-b/snapshots"
		values["LOGVAULT_SECONDARY_VICTORIALOGS_URL"] = "https://victoria-logs-b.example"
		change(values)
		if _, err := parseWithEnv(values, "--partition=20240101"); err == nil {
			t.Fatal("parseConfig accepted an incomplete or ambiguous secondary source configuration")
		}
	}
}

func TestParseConfigRejectsStandbyWithDualRootSettings(t *testing.T) {
	env := testEnv()
	env["LOGVAULT_ARCHIVE_STANDBY_PREFERRED_URL"] = "https://victoria-logs-a.example"
	env["LOGVAULT_SECONDARY_SOURCE_INSTANCE"] = "vl-prod-b"
	env["LOGVAULT_SECONDARY_SNAPSHOT_ROOT"] = "/var/lib/victoria-logs-b/snapshots"
	env["LOGVAULT_SECONDARY_VICTORIALOGS_URL"] = "https://victoria-logs-b.example"
	if _, err := parseWithEnv(env, "--partition=20240101"); err == nil || !strings.Contains(err.Error(), "cannot be combined") {
		t.Fatalf("parseConfig accepted both standby and dual-root modes: %v", err)
	}

	delete(env, "LOGVAULT_SECONDARY_SOURCE_INSTANCE")
	delete(env, "LOGVAULT_SECONDARY_SNAPSHOT_ROOT")
	delete(env, "LOGVAULT_SECONDARY_VICTORIALOGS_URL")
	cfg, err := parseWithEnv(env, "--partition=20240101")
	if err != nil || cfg.standbyPreferredURL != "https://victoria-logs-a.example" {
		t.Fatalf("parse standalone standby config: config=%+v error=%v", cfg, err)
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
	if cfg.retryAttempts != 3 || cfg.retryBase != time.Second || cfg.retryMax != time.Minute {
		t.Fatalf("unexpected default retries: attempts=%d base=%s max=%s", cfg.retryAttempts, cfg.retryBase, cfg.retryMax)
	}

	env["LOGVAULT_ARCHIVE_SCHEDULE_UTC"] = "03:15"
	env["LOGVAULT_ARCHIVE_RETRY_ATTEMPTS"] = "5"
	env["LOGVAULT_ARCHIVE_RETRY_BASE"] = "2s"
	env["LOGVAULT_ARCHIVE_RETRY_MAX"] = "30s"
	cfg, err = parseWithEnv(env, "--schedule")
	if err != nil || cfg.scheduleRunAt != 3*time.Hour+15*time.Minute || cfg.retryAttempts != 5 || cfg.retryBase != 2*time.Second || cfg.retryMax != 30*time.Second {
		t.Fatalf("parse explicit UTC schedule: config=%+v error=%v", cfg, err)
	}

	for _, tc := range []struct {
		name  string
		setup func(map[string]string) []string
	}{
		{"missing start date", func(values map[string]string) []string {
			delete(values, "LOGVAULT_ARCHIVE_START_DATE")
			return []string{"--schedule"}
		}},
		{"invalid start date", func(values map[string]string) []string {
			values["LOGVAULT_ARCHIVE_START_DATE"] = "20260230"
			return []string{"--schedule"}
		}},
		{"invalid UTC time", func(values map[string]string) []string {
			values["LOGVAULT_ARCHIVE_START_DATE"] = "20261001"
			values["LOGVAULT_ARCHIVE_SCHEDULE_UTC"] = "2am"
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
