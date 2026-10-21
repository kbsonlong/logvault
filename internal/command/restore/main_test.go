package restorecmd

import (
	"bytes"
	"strings"
	"testing"
)

func TestLoadConfigRequiresSeparateArchiveAndStateBuckets(t *testing.T) {
	env := map[string]string{
		"LOGVAULT_S3_REGION":        "us-east-1",
		"LOGVAULT_ARCHIVE_BUCKET":   "archive",
		"LOGVAULT_STATE_BUCKET":     "state",
		"LOGVAULT_S3_ENDPOINT":      "http://localhost:9000",
		"LOGVAULT_S3_ACCESS_KEY":    "local-user",
		"LOGVAULT_S3_SECRET_KEY":    "local-secret",
		"LOGVAULT_S3_SESSION_TOKEN": "session",
	}
	lookup := func(name string) (string, bool) {
		value, ok := env[name]
		return value, ok
	}
	cfg, err := loadConfig(lookup)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.archiveBucket != "archive" || cfg.stateBucket != "state" || cfg.endpoint != "http://localhost:9000" {
		t.Fatalf("unexpected S3 config: %+v", cfg)
	}

	env["LOGVAULT_STATE_BUCKET"] = "archive"
	if _, err := loadConfig(lookup); err == nil || !strings.Contains(err.Error(), "must be different") {
		t.Fatalf("same-bucket config error = %v, want separate-bucket rejection", err)
	}
}

func TestRunHelpDoesNotRequireS3Configuration(t *testing.T) {
	var output bytes.Buffer
	err := run(t.Context(), []string{"--help"}, func(string) (string, bool) { return "", false }, &output)
	if err != nil {
		t.Fatalf("help returned error: %v", err)
	}
	if !strings.Contains(output.String(), "--partition") || !strings.Contains(output.String(), "--destination") {
		t.Fatalf("help output is incomplete: %q", output.String())
	}
}

func TestRunRequiresPartitionAndDestination(t *testing.T) {
	err := run(t.Context(), nil, func(string) (string, bool) { return "", false }, nil)
	if err == nil || !strings.Contains(err.Error(), "usage:") {
		t.Fatalf("argument error = %v, want usage error", err)
	}
}
