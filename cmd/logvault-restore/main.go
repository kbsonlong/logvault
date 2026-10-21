package main

import (
	"context"
	"fmt"
	"os"
	"os/signal"
	"syscall"

	restorecmd "logvault/internal/command/restore"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := restorecmd.Run(ctx, os.Args[1:], os.LookupEnv, os.Stdout); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
