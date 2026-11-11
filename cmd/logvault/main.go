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
	restorecmd "logvault/internal/command/restore"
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
		Short:         "LogVault archive and restore tools",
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
		newRawCommand("restore (--partition <partition-id> --destination <new-directory> | --region <region> --from-date <date> --to-date <date> --storage-data-path <path>)", "verify and restore committed archives", "Single-partition mode downloads and verifies a snapshot into a new directory. Date-range mode verifies every committed partition, then atomically publishes the restored partitions directory into an empty VictoriaLogs storage path. Keep VictoriaLogs stopped during restore. S3 settings are supplied through LOGVAULT_* or AWS_* environment variables.", func(cmd *cobra.Command, args []string) error {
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
