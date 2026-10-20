package main

import (
	"strings"
	"testing"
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
	cfg, err := parseWithEnv(env, "--partition=20240101")
	if err != nil {
		t.Fatalf("parse valid optional config: %v", err)
	}
	if cfg.vlogsAuthKey != "vl-auth" || cfg.s3Endpoint != "https://s3.example" || cfg.uploadRate != 1048576 || cfg.sessionToken != "session" {
		t.Fatalf("optional values were not parsed: %+v", cfg)
	}
}
