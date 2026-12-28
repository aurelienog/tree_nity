package client

import (
	"context"
	"errors"
	"os"
	"testing"

	"tree_nity/internal/ipc"
)

func TestExecuteNilCommand(t *testing.T) {
	c := NewClient("test")

	_, err := c.Execute(context.Background(), nil)

	if !errors.Is(err, ErrInvalidCommand) {
		t.Errorf("expected ErrInvalidCommand, got %v", err)
	}
}

func TestExecuteUnsupportedCommand(t *testing.T) {
	c := NewClient("test")

	command := &Command{
		Name: "unknown",
	}

	_, err := c.Execute(context.Background(), command)

	if !errors.Is(err, ErrUnsupportedCommand) {
		t.Errorf("expected ErrUnsupportedCommand, got %v", err)
	}
}

func TestCheckResponseSuccess(t *testing.T) {
	response := ipc.Response{
		ExitCode: 0,
	}

	err := checkResponse(response)

	if err != nil {
		t.Errorf("expected no error, got %v", err)
	}
}

func TestCheckResponseError(t *testing.T) {
	response := ipc.Response{
		ExitCode: 2,
		ErrMsg:   "topic not found",
	}

	err := checkResponse(response)

	if err == nil {
		t.Fatal("expected an error, got nil")
	}

	var serverErr *ServerError
	if !errors.As(err, &serverErr) {
		t.Fatalf("expected ServerError, got %T", err)
	}

	if serverErr.ExitCode != 2 {
		t.Errorf("expected exit code 2, got %d", serverErr.ExitCode)
	}

	if serverErr.Message != "topic not found" {
		t.Errorf("expected message 'topic not found', got %q", serverErr.Message)
	}
}

func TestSendRequestInvalidIPCPath(t *testing.T) {
	c := NewClient(t.TempDir() + "/missing.fifo")

	_, err := c.sendRequest(ipc.Request{Op: ipc.OpList})

	if !errors.Is(err, ErrInvalidIPC) {
		t.Errorf("expected ErrInvalidIPC, got %v", err)
	}
}

func TestSendRequestInvalidIPCFile(t *testing.T) {
	path := t.TempDir() + "/not-a-fifo"

	if err := os.WriteFile(path, []byte("test"), 0600); err != nil {
		t.Fatal(err)
	}

	c := NewClient(path)

	_, err := c.sendRequest(ipc.Request{Op: ipc.OpList})

	if !errors.Is(err, ErrInvalidIPC) {
		t.Errorf("expected ErrInvalidIPC, got %v", err)
	}
}
