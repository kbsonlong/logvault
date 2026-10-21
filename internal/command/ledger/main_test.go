package ledgercmd

import (
	"context"
	"strings"
	"testing"
)

func TestRunRequiresDistinctReaderAndWriterTokens(t *testing.T) {
	sharedToken := strings.Repeat("x", 32)
	env := map[string]string{
		"AWS_REGION":                   "us-east-1",
		"LOGVAULT_LEDGER_BUCKET":       "ledger-state",
		"LOGVAULT_LEDGER_BEARER_TOKEN": sharedToken,
		"LOGVAULT_LEDGER_WRITER_TOKEN": sharedToken,
		"LOGVAULT_LEDGER_WRITER_ID":    "vector-writer",
	}
	err := Run(context.Background(), nil, func(key string) string { return env[key] })
	if err == nil || !strings.Contains(err.Error(), "distinct reader and writer tokens") {
		t.Fatalf("Run() error = %v, want distinct-token validation", err)
	}
}
