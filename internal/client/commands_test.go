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

func TestParseSubscribeCommand(t *testing.T) {
	args := []string{"/tmp/treenity", "subscribe", "orders", "client_01"}

	command, err := ParseArgs(args)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if command.Name != "subscribe" {
		t.Errorf("expected command subscribe, got %s", command.Name)
	}

	if command.Topic != "orders" {
		t.Errorf("expected topic orders, got %s", command.Topic)
	}

	if command.ClientID != "client_01" {
		t.Errorf("expected client ID client_01, got %s", command.ClientID)
	}

	if command.Offset != nil {
		t.Errorf("expected nil offset, got %d", *command.Offset)
	}

	if command.Prefix != "" {
		t.Errorf("expected empty prefix, got %q", command.Prefix)
	}

	if command.Raw {
		t.Error("expected Raw to be false")
	}
}

func TestParseSubscribePrefix(t *testing.T) {
	args := []string{
		"/tmp/treenity", "subscribe", "orders", "client_01",
		"--prefix", "order.",
	}

	command, err := ParseArgs(args)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if command.Prefix != "order." {
		t.Errorf("expected prefix order., got %q", command.Prefix)
	}
}

func TestParseSubscribeOffset(t *testing.T) {
	args := []string{
		"/tmp/treenity", "subscribe", "orders", "client_01",
		"--offset", "10",
	}

	command, err := ParseArgs(args)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if command.Offset == nil || *command.Offset != 10 {
		t.Errorf("expected offset 10, got %v", command.Offset)
	}
}

func TestParseSubscribeOffsetZero(t *testing.T) {
	args := []string{
		"/tmp/treenity", "subscribe", "orders", "client_01",
		"--offset", "0",
	}

	command, err := ParseArgs(args)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if command.Offset == nil {
		t.Fatal("expected offset pointer, got nil")
	}

	if *command.Offset != 0 {
		t.Errorf("expected offset 0, got %d", *command.Offset)
	}
}

func TestParseSubscribeRaw(t *testing.T) {
	args := []string{
		"/tmp/treenity", "subscribe", "orders", "client_01", "--raw",
	}

	command, err := ParseArgs(args)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if !command.Raw {
		t.Error("expected Raw to be true")
	}
}

func TestParseSubscribeAllFlags(t *testing.T) {
	args := []string{
		"/tmp/treenity", "subscribe", "orders", "client_01",
		"--prefix", "order.",
		"--offset", "5",
		"--raw",
	}

	command, err := ParseArgs(args)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if command.Prefix != "order." {
		t.Errorf("expected prefix order., got %q", command.Prefix)
	}

	if command.Offset == nil || *command.Offset != 5 {
		t.Errorf("expected offset 5, got %v", command.Offset)
	}

	if !command.Raw {
		t.Error("expected Raw to be true")
	}
}

func TestParseSubscribeMissingTopic(t *testing.T) {
	_, err := ParseArgs([]string{
		"/tmp/treenity", "subscribe", "client_01",
	})

	if err == nil {
		t.Fatal("expected error when topic name is missing")
	}
}

func TestParseSubscribeMissingClientID(t *testing.T) {
	_, err := ParseArgs([]string{
		"/tmp/treenity", "subscribe", "orders",
	})

	if err == nil {
		t.Fatal("expected error when client ID is missing")
	}
}

func TestParseSubscribeInvalidTopic(t *testing.T) {
	_, err := ParseArgs([]string{
		"/tmp/treenity", "subscribe", "orders@", "client_01",
	})

	if err == nil {
		t.Fatal("expected error for invalid topic name")
	}
}

func TestParseSubscribeInvalidClientID(t *testing.T) {
	_, err := ParseArgs([]string{
		"/tmp/treenity", "subscribe", "orders", "client@01",
	})

	if err == nil {
		t.Fatal("expected error for invalid client ID")
	}
}
