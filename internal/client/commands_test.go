package client

import (
	"errors"
	"testing"
)

func TestParseCreateCommand(t *testing.T) {
	args := []string{"/tmp/treenity", "create", "orders"}

	command, err := ParseArgs(args)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if command.IPCIdentifier != "/tmp/treenity" {
		t.Errorf("expected IPC identifier /tmp/treenity, got %s", command.IPCIdentifier)
	}

	if command.Name != "create" {
		t.Errorf("expected command create, got %s", command.Name)
	}

	if command.Topic != "orders" {
		t.Errorf("expected topic orders, got %s", command.Topic)
	}
}

func TestParseListCommand(t *testing.T) {
	args := []string{"/tmp/treenity", "list"}

	command, err := ParseArgs(args)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if command.Name != "list" {
		t.Errorf("expected command list, got %s", command.Name)
	}

	if command.IPCIdentifier != "/tmp/treenity" {
		t.Errorf("expected IPC identifier /tmp/treenity, got %s", command.IPCIdentifier)
	}
}

func TestParseInfoCommand(t *testing.T) {
	args := []string{"/tmp/treenity", "info", "client_01"}

	command, err := ParseArgs(args)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if command.Name != "info" {
		t.Errorf("expected command info, got %s", command.Name)
	}

	if command.ClientID != "client_01" {
		t.Errorf("expected client ID client_01, got %s", command.ClientID)
	}
}

func TestParseMissingIPCIdentifier(t *testing.T) {
	_, err := ParseArgs([]string{})

	if !errors.Is(err, ErrMissingIPCIdentifier) {
		t.Errorf("expected ErrMissingIPCIdentifier, got %v", err)
	}
}

func TestParseCreateMissingTopic(t *testing.T) {
	_, err := ParseArgs([]string{"/tmp/treenity", "create"})

	if err == nil {
		t.Fatal("expected error when topic name is missing")
	}
}

func TestParseInfoMissingClientID(t *testing.T) {
	_, err := ParseArgs([]string{"/tmp/treenity", "info"})

	if err == nil {
		t.Fatal("expected error when client ID is missing")
	}
}

func TestParseListWithExtraArguments(t *testing.T) {
	_, err := ParseArgs([]string{"/tmp/treenity", "list", "orders"})

	if err == nil {
		t.Fatal("expected error when list receives extra arguments")
	}
}

func TestParseUnknownCommand(t *testing.T) {
	_, err := ParseArgs([]string{"/tmp/treenity", "unknown"})

	if err == nil {
		t.Fatal("expected error for unknown command")
	}
}

func TestParseProduceCommand(t *testing.T) {
	args := []string{"/tmp/treenity", "produce", "orders"}

	command, err := ParseArgs(args)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if command.Name != "produce" {
		t.Errorf("expected command produce, got %s", command.Name)
	}

	if command.Topic != "orders" {
		t.Errorf("expected topic orders, got %s", command.Topic)
	}

	if command.Raw {
		t.Error("expected Raw to be false")
	}
}

func TestParseProduceRawCommand(t *testing.T) {
	args := []string{"/tmp/treenity", "produce", "orders", "--raw"}

	command, err := ParseArgs(args)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if !command.Raw {
		t.Error("expected Raw to be true")
	}

	if command.Name != "produce" {
		t.Errorf("expected command produce, got %s", command.Name)
	}
}

func TestParseProduceMissingTopic(t *testing.T) {
	_, err := ParseArgs([]string{"/tmp/treenity", "produce"})

	if err == nil {
		t.Fatal("expected error when topic name is missing")
	}
}

func TestParseCreateInvalidTopic(t *testing.T) {
	_, err := ParseArgs([]string{"/tmp/treenity", "create", "orders@"})

	if err == nil {
		t.Fatal("expected error for invalid topic name")
	}
}

func TestParseInfoInvalidClientID(t *testing.T) {
	_, err := ParseArgs([]string{"/tmp/treenity", "info", "client@01"})

	if err == nil {
		t.Fatal("expected error for invalid client ID")
	}
}
