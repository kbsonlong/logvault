package main

import (
	"context"
	"fmt"
	"os"
	"os/signal"
	"syscall"

	ledgercmd "logvault/internal/command/ledger"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := ledgercmd.Run(ctx, os.Args[1:], os.Getenv); err != nil {
		fmt.Fprintln(os.Stderr, "logvault-ledger: configuration or server failure")
		os.Exit(1)
	}
}
