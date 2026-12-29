package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/signal"
	"syscall"

	"tree_nity/internal/client"
	"tree_nity/internal/config"
)

func main() {
	os.Exit(run(os.Args[1:]))
}

func run(args []string) int {
	// Capture SIGINT and SIGTERM.
	ctx, stop := signal.NotifyContext(
		context.Background(),
		os.Interrupt,
		syscall.SIGTERM,
		syscall.SIGHUP,
	)
	defer stop()

	// Parse command-line arguments.
	command, err := client.ParseArgs(args)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return config.ExitGeneralError
	}

	// Initialize the client.
	c := client.NewClient(command.IPCIdentifier)

	// Execute the requested command with the signal context.
	result, err := c.Execute(ctx, command)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return getExitCode(err)
	}

	// Print the command result.
	if result != "" {
		fmt.Println(result)
	}

	return config.ExitSuccess
}

func getExitCode(err error) int {
	var serverErr *client.ServerError
	if errors.As(err, &serverErr) {
		return int(serverErr.ExitCode)
	}

	if errors.Is(err, client.ErrServerDisconnected) {
		return config.ExitIPCError
	}

	return config.ExitGeneralError
}
