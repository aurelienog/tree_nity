package client

import (
	"bytes"
	"context"
	"errors"
	"strings"
	"testing"

	"tree_nity/internal/config"
)

func TestParseTextMessage(t *testing.T) {
	tests := []struct {
		name      string
		input     string
		wantKey   string
		wantValue string
		wantErr   bool
	}{
		{
			name:      "basic message",
			input:     "user:Alice",
			wantKey:   "user",
			wantValue: "Alice",
		},
		{
			name:      "message with spaces",
			input:     "order:Order created",
			wantKey:   "order",
			wantValue: "Order created",
		},
		{
			name:      "multiple separators",
			input:     "url:https://example.com:8080",
			wantKey:   "url",
			wantValue: "https://example.com:8080",
		},
		{
			name:    "missing separator",
			input:   "invalidmessage",
			wantErr: true,
		},
		{
			name:      "empty value",
			input:     "key:",
			wantKey:   "key",
			wantValue: "",
		},
		{
			name:      "empty key",
			input:     ":value",
			wantKey:   "",
			wantValue: "value",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			key, value, err := parseTextMessage(tt.input)

			if (err != nil) != tt.wantErr {
				t.Fatalf("unexpected error: %v", err)
			}

			if tt.wantErr {
				return
			}

			if !bytes.Equal(key, []byte(tt.wantKey)) {
				t.Errorf("expected key %q, got %q", tt.wantKey, key)
			}

			if !bytes.Equal(value, []byte(tt.wantValue)) {
				t.Errorf("expected value %q, got %q", tt.wantValue, value)
			}
		})
	}
}

func TestProduceTextIntegration(t *testing.T) {
	c, _ := startTestServer(t)

	input := strings.NewReader(
		"user:Alice\norder:Order created\n",
	)

	_, err := c.Execute(context.Background(), &Command{
		Name:  "create",
		Topic: "orders",
	})
	if err != nil {
		t.Fatalf("could not create topic: %v", err)
	}

	err = c.produceText("orders", input)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
}

func TestProduceTextLineTooLarge(t *testing.T) {
	input := strings.NewReader(
		"key:" + strings.Repeat("a", config.MaxPayloadSize),
	)

	c := NewClient("/nonexistent/server.fifo")

	err := c.produceText("orders", input)

	if err == nil {
		t.Fatal("expected an error for an oversized message")
	}

	if !strings.Contains(err.Error(), "maximum payload size") {
		t.Fatalf("expected payload size error, got: %v", err)
	}
}

func TestProduceTextEmptyInput(t *testing.T) {
	c := NewClient("/nonexistent/server.fifo")

	err := c.produceText("orders", strings.NewReader(""))

	if err != nil {
		t.Fatalf("expected no error for empty input, got: %v", err)
	}
}

func TestProduceTextInvalidMessage(t *testing.T) {
	c := NewClient("/nonexistent/server.fifo")

	input := strings.NewReader("invalidmessage\n")

	err := c.produceText("orders", input)

	if err == nil {
		t.Fatal("expected an error for invalid message format")
	}

	if !strings.Contains(err.Error(), "expected key:body") {
		t.Fatalf("unexpected error: %v", err)
	}
}

func TestSendMessageMapsRemovedFIFOToServerDisconnected(t *testing.T) {
	c := NewClient(t.TempDir() + "/removed.server.fifo")

	// Before producing, checkTopicExists must still report ErrInvalidIPC (exit code 1).
	if err := c.checkTopicExists("orders"); !errors.Is(err, ErrInvalidIPC) {
		t.Fatalf("checkTopicExists() err = %v, want %v", err, ErrInvalidIPC)
	}

	// Once producing has started, a vanished server FIFO means the server shut down (exit code 3).
	if err := c.sendMessage("orders", []byte("k"), []byte("v")); !errors.Is(err, ErrServerDisconnected) {
		t.Fatalf("sendMessage() err = %v, want %v", err, ErrServerDisconnected)
	}
}
