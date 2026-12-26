package main

import (
	"fmt"
	"os"
	"os/signal"
	"syscall"

	"tree_nity/internal/config"
	"tree_nity/internal/server"
)

func main() {
	if len(os.Args) > 1 {
		fmt.Fprintln(os.Stderr, "usage: ./server")
		os.Exit(config.ExitGeneralError)
	}

	srv := server.New()
	if err := srv.Start(); err != nil {
		fmt.Fprintf(os.Stderr, "server: failed to start: %v\n", err)
		os.Exit(config.ExitIPCError)
	}

	// Print ONLY the IPC identifier to stdout (strictly required by the subject).
	fmt.Println(srv.IPCPath())

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)

	serveErrCh := make(chan error, 1)
	go func() {
		serveErrCh <- srv.Serve()
	}()

	select {
	case <-sigCh:
		srv.Shutdown()
		if err := <-serveErrCh; err != nil {
			fmt.Fprintf(os.Stderr, "server: serve error during shutdown: %v\n", err)
			os.Exit(config.ExitIPCError)
		}
	case err := <-serveErrCh:
		srv.Shutdown()
		if err != nil {
			fmt.Fprintf(os.Stderr, "server: fatal error: %v\n", err)
			os.Exit(config.ExitIPCError)
		}
	}

	os.Exit(config.ExitSuccess)
}
