package client

import (
	"bytes"
	"context"
	"io"
	"strings"
	"testing"
	"time"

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

	_, err := c.Execute(context.Background(), &Command{
		Name:  "create",
		Topic: "orders",
	})
	if err != nil {
		t.Fatalf("could not create topic: %v", err)
	}

	input := strings.NewReader(
		"user:Alice\norder:Order created\n",
	)

	err = c.produce(context.Background(), "orders", false, input)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
}

func TestReadTextInput(t *testing.T) {
	input := strings.NewReader("user:Alice\norder:Created\n")
	ch := make(chan producerItem, 2)

	c := &Client{}
	c.readTextInput(input, ch)

	if len(ch) != 2 {
		t.Fatalf("expected 2 messages, got %d", len(ch))
	}

	first := <-ch
	if string(first.key) != "user" || string(first.value) != "Alice" {
		t.Errorf("unexpected first message: %+v", first)
	}

	second := <-ch
	if string(second.key) != "order" || string(second.value) != "Created" {
		t.Errorf("unexpected second message: %+v", second)
	}
}

func TestReadTextInputEmptyLines(t *testing.T) {
	input := strings.NewReader("\nuser:Alice\n\n")
	ch := make(chan producerItem, 1)

	c := &Client{}
	c.readTextInput(input, ch)

	if len(ch) != 1 {
		t.Fatalf("expected 1 message, got %d", len(ch))
	}

	item := <-ch
	if string(item.key) != "user" || string(item.value) != "Alice" {
		t.Errorf("unexpected message: %+v", item)
	}
}

func TestReadTextInputLineTooLarge(t *testing.T) {
	input := strings.NewReader(
		"key:" + strings.Repeat("a", config.MaxPayloadSize),
	)
	ch := make(chan producerItem, 1)

	c := &Client{}
	c.readTextInput(input, ch)

	item := <-ch

	if item.err == nil {
		t.Fatal("expected an error for oversized message")
	}

	if !strings.Contains(item.err.Error(), "maximum payload size") {
		t.Errorf("unexpected error: %v", item.err)
	}
}

func TestReadTextInputInvalidMessage(t *testing.T) {
	input := strings.NewReader("invalidmessage\n")
	ch := make(chan producerItem, 1)

	c := &Client{}
	c.readTextInput(input, ch)

	item := <-ch

	if item.err == nil {
		t.Fatal("expected an error for invalid message")
	}

	if !strings.Contains(item.err.Error(), "expected key:body") {
		t.Errorf("unexpected error: %v", item.err)
	}
}

type blockingReader struct {
	started chan struct{}
	release chan struct{}
}

func (r *blockingReader) Read(p []byte) (int, error) {
	close(r.started)
	<-r.release
	return 0, io.EOF
}

func TestProduceCancelWhileWaitingForInput(t *testing.T) {
	c, _ := startTestServer(t)

	if _, err := c.Execute(context.Background(), &Command{
		Name:  "create",
		Topic: "orders",
	}); err != nil {
		t.Fatalf("failed to create topic: %v", err)
	}

	reader := &blockingReader{
		started: make(chan struct{}),
		release: make(chan struct{}),
	}
	defer close(reader.release)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	done := make(chan error, 1)

	go func() {
		done <- c.produce(ctx, "orders", false, reader)
	}()

	// Esperamos a que la goroutine empiece a leer stdin.
	select {
	case <-reader.started:
	case <-time.After(2 * time.Second):
		t.Fatal("producer did not start reading input")
	}

	// Simulamos Ctrl+C.
	cancel()

	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("expected clean cancellation, got: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("producer did not stop after context cancellation")
	}
}
