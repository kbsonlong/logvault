package main

import (
	"context"
	"strings"
	"testing"
)

func TestExecuteShowsTopLevelHelp(t *testing.T) {
	var output strings.Builder
	if err := execute(context.Background(), []string{"--help"}, nil, nil, &output, &output); err != nil {
		t.Fatalf("execute() error = %v", err)
	}
	for _, command := range []string{"archive", "restore"} {
		if !strings.Contains(output.String(), command) {
			t.Errorf("help output does not include %q: %s", command, output.String())
		}
	}
	if strings.Contains(output.String(), "sidecar") {
		t.Errorf("top-level help exposes the obsolete sidecar command: %s", output.String())
	}
}

func TestExecuteShowsSubcommandHelp(t *testing.T) {
	var output strings.Builder
	if err := execute(context.Background(), []string{"restore", "--help"}, nil, nil, &output, &output); err != nil {
		t.Fatalf("execute() error = %v", err)
	}
	if !strings.Contains(output.String(), "restore") {
		t.Fatalf("unexpected help output: %s", output.String())
	}
}

func TestExecuteRejectsUnknownSubcommand(t *testing.T) {
	var output strings.Builder
	err := execute(context.Background(), []string{"unknown"}, nil, nil, &output, &output)
	if err == nil || !strings.Contains(err.Error(), "unknown command") {
		t.Fatalf("execute() error = %v, want unknown command", err)
	}
}

func TestExecuteDispatchesArchiveArguments(t *testing.T) {
	err := execute(context.Background(), []string{"archive"}, func(string) string { return "" }, nil, nil, nil)
	if err == nil || !strings.Contains(err.Error(), "provide either --partition") {
		t.Fatalf("execute() error = %v, want archive argument validation", err)
	}
}
