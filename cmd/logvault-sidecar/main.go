package main

import (
	"context"
	"fmt"
	"os"
	"os/signal"
	"syscall"

	sidecarcmd "logvault/internal/command/sidecar"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := sidecarcmd.Run(ctx, os.Args[1:], os.Getenv); err != nil {
		fmt.Fprintln(os.Stderr, "logvault-sidecar: startup or server failure")
		os.Exit(1)
	}
}
