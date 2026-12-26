package main

import (
	"errors"
	"fmt"
	"os"

	"tree_nity/internal/client"
	"tree_nity/internal/config"
	"tree_nity/internal/ipc"
)

func main() {
	os.Exit(run(os.Args[1:]))
}

func run(args []string) int {
	// Parse command-line arguments.
	command, err := client.ParseArgs(args)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return config.ExitGeneralError
	}

	// Initialize the client.
	c := client.NewClient(command.IPCIdentifier)

	// Execute the requested command.
	result, err := c.Execute(command)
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

	if errors.Is(err, ipc.ErrServerDisconnected) {
		return config.ExitIPCError
	}

	if errors.Is(err, ipc.ErrInvalidIPC) {
		return config.ExitGeneralError
	}

	return config.ExitGeneralError
}
