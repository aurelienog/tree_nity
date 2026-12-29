package client

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"io"
	"testing"

	"tree_nity/internal/config"
)

func encodeRawMessage(key, value []byte) []byte {
	var buffer bytes.Buffer

	// Write key size.
	_ = binary.Write(&buffer, binary.LittleEndian, uint32(len(key)))

	// Write key.
	buffer.Write(key)

	// Write value size.
	_ = binary.Write(&buffer, binary.LittleEndian, uint32(len(value)))

	// Write value.
	buffer.Write(value)

	return buffer.Bytes()
}

func TestReadRawMessage(t *testing.T) {
	input := bytes.NewReader(
		encodeRawMessage([]byte("user"), []byte("Alice")),
	)

	key, value, err := readRawMessage(input)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if !bytes.Equal(key, []byte("user")) {
		t.Errorf("expected key %q, got %q", "user", key)
	}

	if !bytes.Equal(value, []byte("Alice")) {
		t.Errorf("expected value %q, got %q", "Alice", value)
	}
}

func TestReadRawMessageEmptyFields(t *testing.T) {
	input := bytes.NewReader(
		encodeRawMessage([]byte{}, []byte{}),
	)

	key, value, err := readRawMessage(input)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if len(key) != 0 {
		t.Errorf("expected empty key, got %q", key)
	}

	if len(value) != 0 {
		t.Errorf("expected empty value, got %q", value)
	}
}

func TestReadRawMessageTooLarge(t *testing.T) {
	key := bytes.Repeat([]byte("a"), config.MaxPayloadSize+1)

	input := bytes.NewReader(
		encodeRawMessage(key, []byte("value")),
	)

	_, _, err := readRawMessage(input)

	if err == nil {
		t.Fatal("expected error for oversized key")
	}
}

func TestReadRawMessageTotalPayloadTooLarge(t *testing.T) {
	key := bytes.Repeat([]byte("a"), 600)
	value := bytes.Repeat([]byte("b"), 425)

	input := bytes.NewReader(
		encodeRawMessage(key, value),
	)

	_, _, err := readRawMessage(input)

	if err == nil {
		t.Fatal("expected error for oversized payload")
	}
}

func TestReadRawMessageEmptyInput(t *testing.T) {
	input := bytes.NewReader([]byte{})

	_, _, err := readRawMessage(input)

	if !errors.Is(err, io.EOF) {
		t.Fatalf("expected io.EOF, got: %v", err)
	}
}

func TestReadRawMessageIncompleteKeySize(t *testing.T) {
	input := bytes.NewReader([]byte{0x04, 0x00})

	_, _, err := readRawMessage(input)

	if !errors.Is(err, ErrIncompleteRawMessage) {
		t.Fatalf("expected io.ErrIncompleteRawMessage, got: %v", err)
	}
}

func TestReadRawMessageIncompleteKey(t *testing.T) {
	var buffer bytes.Buffer

	binary.Write(&buffer, binary.LittleEndian, uint32(4))
	buffer.Write([]byte("us"))

	_, _, err := readRawMessage(&buffer)

	if !errors.Is(err, ErrIncompleteRawMessage) {
		t.Fatalf("expected io.ErrIncompleteRawMessage, got: %v", err)
	}
}

func TestReadRawMessageIncompleteValueSize(t *testing.T) {
	var buffer bytes.Buffer

	_ = binary.Write(&buffer, binary.LittleEndian, uint32(2))
	buffer.Write([]byte("id"))
	buffer.Write([]byte{0x05, 0x00}) // Solo 2 de los 4 bytes del value size.

	_, _, err := readRawMessage(&buffer)

	if !errors.Is(err, ErrIncompleteRawMessage) {
		t.Errorf("expected io.ErrIncompleteRawMessage, got %v", err)
	}
}

func TestReadRawMessageIncompleteValue(t *testing.T) {
	var buffer bytes.Buffer

	_ = binary.Write(&buffer, binary.LittleEndian, uint32(2))
	buffer.Write([]byte("id"))
	_ = binary.Write(&buffer, binary.LittleEndian, uint32(5))
	buffer.Write([]byte("Al")) // Solo 2 de los 5 bytes del value.

	_, _, err := readRawMessage(&buffer)

	if !errors.Is(err, ErrIncompleteRawMessage) {
		t.Errorf("expected io.ErrIncompleteRawMessage, got %v", err)
	}
}

func TestReadRawMessageMultipleMessages(t *testing.T) {
	first := encodeRawMessage([]byte("user"), []byte("Alice"))
	second := encodeRawMessage([]byte("city"), []byte("Madrid"))

	input := bytes.NewReader(append(first, second...))

	key, value, err := readRawMessage(input)
	if err != nil {
		t.Fatalf("unexpected error reading first message: %v", err)
	}
	if string(key) != "user" || string(value) != "Alice" {
		t.Errorf("unexpected first message: key=%q value=%q", key, value)
	}

	key, value, err = readRawMessage(input)
	if err != nil {
		t.Fatalf("unexpected error reading second message: %v", err)
	}
	if string(key) != "city" || string(value) != "Madrid" {
		t.Errorf("unexpected second message: key=%q value=%q", key, value)
	}

	_, _, err = readRawMessage(input)
	if !errors.Is(err, io.EOF) {
		t.Errorf("expected io.EOF after all messages, got %v", err)
	}
}

func TestProduceRawIntegration(t *testing.T) {
	c, _ := startTestServer(t)

	if _, err := c.Execute(context.Background(), &Command{
		Name:  "create",
		Topic: "orders",
	}); err != nil {
		t.Fatalf("failed to create topic: %v", err)
	}

	input := bytes.NewReader(
		encodeRawMessage([]byte("user"), []byte("Alice")),
	)

	if err := c.produce(context.Background(), "orders", true, input); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
}

func TestProduceRawMultipleMessages(t *testing.T) {
	c, _ := startTestServer(t)

	if _, err := c.Execute(context.Background(), &Command{Name: "create", Topic: "orders"}); err != nil {
		t.Fatalf("failed to create topic: %v", err)
	}

	first := encodeRawMessage([]byte("user"), []byte("Alice"))
	second := encodeRawMessage([]byte("city"), []byte("Madrid"))

	input := bytes.NewReader(append(first, second...))

	if err := c.produce(context.Background(), "orders", true, input); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
}

func TestReadRawInput(t *testing.T) {
	input := bytes.NewReader(
		encodeRawMessage([]byte("user"), []byte("Alice")),
	)
	ch := make(chan producerItem, 1)

	c := &Client{}
	c.readRawInput(input, ch)

	if len(ch) != 1 {
		t.Fatalf("expected 1 message, got %d", len(ch))
	}

	item := <-ch

	if item.err != nil {
		t.Fatalf("unexpected error: %v", item.err)
	}

	if !bytes.Equal(item.key, []byte("user")) {
		t.Errorf("expected key %q, got %q", "user", item.key)
	}

	if !bytes.Equal(item.value, []byte("Alice")) {
		t.Errorf("expected value %q, got %q", "Alice", item.value)
	}
}

func TestReadRawInputMultipleMessages(t *testing.T) {
	first := encodeRawMessage([]byte("user"), []byte("Alice"))
	second := encodeRawMessage([]byte("city"), []byte("Madrid"))

	input := bytes.NewReader(append(first, second...))
	ch := make(chan producerItem, 2)

	c := &Client{}
	c.readRawInput(input, ch)

	if len(ch) != 2 {
		t.Fatalf("expected 2 messages, got %d", len(ch))
	}

	firstItem := <-ch
	secondItem := <-ch

	if string(firstItem.key) != "user" || string(firstItem.value) != "Alice" {
		t.Errorf("unexpected first message: %+v", firstItem)
	}

	if string(secondItem.key) != "city" || string(secondItem.value) != "Madrid" {
		t.Errorf("unexpected second message: %+v", secondItem)
	}
}

func TestReadRawInputEmptyInput(t *testing.T) {
	input := bytes.NewReader(nil)
	ch := make(chan producerItem, 1)

	c := &Client{}
	c.readRawInput(input, ch)

	if len(ch) != 0 {
		t.Fatalf("expected no messages, got %d", len(ch))
	}
}

func TestReadRawInputIncompleteMessage(t *testing.T) {
	input := bytes.NewReader([]byte{0x04, 0x00})
	ch := make(chan producerItem, 1)

	c := &Client{}
	c.readRawInput(input, ch)

	item := <-ch

	if !errors.Is(item.err, ErrIncompleteRawMessage) {
		t.Fatalf("expected ErrIncompleteRawMessage, got %v", item.err)
	}
}
