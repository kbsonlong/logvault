package main

import (
	"context"
	"fmt"
	"io"
	"os"
	"os/signal"
	"syscall"

	"github.com/spf13/cobra"

	archivecmd "logvault/internal/command/archive"
	ledgercmd "logvault/internal/command/ledger"
	restorecmd "logvault/internal/command/restore"
	sidecarcmd "logvault/internal/command/sidecar"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	root := newRootCommand(ctx, os.Getenv, os.LookupEnv)
	if err := root.Execute(); err != nil {
		fmt.Fprintf(os.Stderr, "logvault: %v\n", err)
		os.Exit(1)
	}
}

func newRootCommand(ctx context.Context, getenv func(string) string, lookupEnv func(string) (string, bool)) *cobra.Command {
	root := &cobra.Command{
		Use:           "logvault",
		Short:         "LogVault archive, snapshot, ledger, and restore tools",
		SilenceUsage:  true,
		SilenceErrors: true,
	}
	root.AddCommand(
		newRawCommand("archive (--partition YYYYMMDD | --schedule)", "create or schedule partition archives", "Partition mode archives one closed partition. Schedule mode performs UTC catch-up scans and retries. Configuration is supplied through LOGVAULT_* environment variables.", func(cmd *cobra.Command, args []string) error {
			if hasHelpArg(args) {
				return cmd.Help()
			}
			return archivecmd.Run(ctx, args, getenv)
		}),
		newRawCommand("sidecar", "serve the VictoriaLogs snapshot API", "Starts the authenticated snapshot API. Configure the snapshot root, VictoriaLogs endpoint, bearer token, listen address, and optional TLS files with LOGVAULT_* environment variables.", func(cmd *cobra.Command, args []string) error {
			if hasHelpArg(args) {
				return cmd.Help()
			}
			return sidecarcmd.Run(ctx, args, getenv)
		}),
		newRawCommand("ledger [flags]", "serve the completeness ledger HTTP API", "Flags: --listen, --s3-region, --state-bucket, --s3-endpoint, --s3-access-key, --s3-secret-key, --s3-session-token, --state-prefix, --reader-token, --writer-token, --writer-id, --s3-force-path-style. Tokens and S3 settings can also be supplied through their LOGVAULT_* or AWS_* environment variables. HTTP API: GET /v1/partitions/{date}/sources/{source}/proof; POST /v1/receipts; POST /v1/partitions/{date}/targets/{target}/seal.", func(cmd *cobra.Command, args []string) error {
			if hasHelpArg(args) {
				return cmd.Help()
			}
			return ledgercmd.Run(ctx, args, getenv)
		}),
		newRawCommand("restore --partition <region>/YYYYMMDD --destination <new-directory>", "verify and download a committed archive", "Downloads only the authoritative committed generation, verifies object versions and checksums, and writes files to a new isolated directory. S3 settings are supplied through LOGVAULT_* or AWS_* environment variables.", func(cmd *cobra.Command, args []string) error {
			if hasHelpArg(args) {
				return cmd.Help()
			}
			return restorecmd.Run(ctx, args, lookupEnv, cmd.OutOrStdout())
		}),
	)
	return root
}

func newRawCommand(use, short, long string, runE func(*cobra.Command, []string) error) *cobra.Command {
	return &cobra.Command{
		Use:                use,
		Short:              short,
		Long:               long,
		DisableFlagParsing: true,
		RunE:               runE,
	}
}

func hasHelpArg(args []string) bool {
	for _, arg := range args {
		if arg == "--help" || arg == "-h" {
			return true
		}
	}
	return false
}

func execute(ctx context.Context, args []string, getenv func(string) string, lookupEnv func(string) (string, bool), stdout, stderr io.Writer) error {
	root := newRootCommand(ctx, getenv, lookupEnv)
	root.SetArgs(args)
	root.SetOut(stdout)
	root.SetErr(stderr)
	return root.Execute()
}
