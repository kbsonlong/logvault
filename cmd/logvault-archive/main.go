package main

import (
	"context"
	"fmt"
	"os"
	"os/signal"
	"syscall"

	archivecmd "logvault/internal/command/archive"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := archivecmd.Run(ctx, os.Args[1:], os.Getenv); err != nil {
		fmt.Fprintln(os.Stderr, "logvault-archive: configuration or archive operation failed")
		os.Exit(1)
	}
}
