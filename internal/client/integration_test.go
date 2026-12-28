package client

import (
	"context"
	"testing"
	"time"

	"tree_nity/internal/server"
)

func startTestServer(t *testing.T) (*Client, *server.Server) {
	t.Helper()

	dir := t.TempDir()
	ipcPath := dir + "/server.fifo"

	srv := server.NewWithPath(ipcPath)

	if err := srv.Start(); err != nil {
		t.Fatalf("failed to start server: %v", err)
	}

	serveDone := make(chan error, 1)

	go func() {
		serveDone <- srv.Serve()
	}()

	t.Cleanup(func() {
		srv.ShutdownWithTimeout(100 * time.Millisecond)

		select {
		case err := <-serveDone:
			if err != nil {
				t.Errorf("server stopped with error: %v", err)
			}
		case <-time.After(2 * time.Second):
			t.Error("server did not stop in time")
		}
	})

	return NewClient(srv.IPCPath()), srv
}

func TestCreateTopicIntegration(t *testing.T) {
	c, _ := startTestServer(t)

	command := &Command{
		Name:  "create",
		Topic: "news",
	}

	result, err := c.Execute(context.Background(), command)
	if err != nil {
		t.Fatalf("expected no error, got %v", err)
	}

	if result != "topic created" {
		t.Errorf("expected 'topic created', got %q", result)
	}
}

func TestListTopicsIntegration(t *testing.T) {
	c, _ := startTestServer(t)

	// Create topics through the client.
	topics := []string{"news", "sports"}

	for _, name := range topics {
		_, err := c.Execute(context.Background(), &Command{
			Name:  "create",
			Topic: name,
		})
		if err != nil {
			t.Fatalf("failed to create topic %q: %v", name, err)
		}
	}

	// Retrieve the topic list.
	result, err := c.Execute(context.Background(), &Command{
		Name: "list",
	})
	if err != nil {
		t.Fatalf("failed to list topics: %v", err)
	}

	expected := "news,sports"
	if result != expected {
		t.Errorf("expected %q, got %q", expected, result)
	}
}

func TestGetConsumerInfoIntegration(t *testing.T) {
	c, _ := startTestServer(t)

	// Request information about a consumer that does not exist.
	_, err := c.Execute(context.Background(), &Command{
		Name:     "info",
		ClientID: "consumer1",
	})

	if err == nil {
		t.Fatal("expected an error for an unknown consumer")
	}

	serverErr, ok := err.(*ServerError)
	if !ok {
		t.Fatalf("expected ServerError, got %T", err)
	}

	if serverErr.ExitCode != 2 {
		t.Errorf("expected exit code 2, got %d", serverErr.ExitCode)
	}
}
