package message

import (
	"bytes"
	"errors"
	"testing"

	"tree_nity/internal/config"
)

func TestNewMessage(t *testing.T) {
	tests := []struct {
		name    string
		key     []byte
		value   []byte
		wantErr error
	}{
		{
			name:    "valid text message",
			key:     []byte("user.create"),
			value:   []byte(`{"user":"reach","age":25}`),
			wantErr: nil,
		},
		{
			name:    "empty key and empty value",
			key:     []byte{},
			value:   []byte{},
			wantErr: nil,
		},
		{
			name:    "nil key and nil value",
			key:     nil,
			value:   nil,
			wantErr: nil,
		},
		{
			name:    "arbitrary binary data with null bytes",
			key:     []byte{0x00, 0x01, 0xff, 0xfe},
			value:   []byte{0xde, 0xad, 0x00, 0xbe, 0xef},
			wantErr: nil,
		},
		{
			name:    "exact 1024-byte limit passes",
			key:     bytes.Repeat([]byte("k"), 24),
			value:   bytes.Repeat([]byte("v"), 1000),
			wantErr: nil,
		},
		{
			name:    "1025 bytes fails",
			key:     bytes.Repeat([]byte("k"), 25),
			value:   bytes.Repeat([]byte("v"), 1000),
			wantErr: ErrMessageTooLarge,
		},
		{
			name:    "multibyte UTF-8 counts bytes not characters",
			key:     []byte{},
			value:   bytes.Repeat([]byte("ñ"), 513), // 513 * 2 = 1026 bytes > 1024
			wantErr: ErrMessageTooLarge,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			msg, err := New(tc.key, tc.value)
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("New() error = %v, want %v", err, tc.wantErr)
			}
			if tc.wantErr != nil {
				return
			}
			if !bytes.Equal(msg.Key, tc.key) {
				t.Errorf("Key = %v, want %v", msg.Key, tc.key)
			}
			if !bytes.Equal(msg.Value, tc.value) {
				t.Errorf("Value = %v, want %v", msg.Value, tc.value)
			}
			if msg.Offset != 0 {
				t.Errorf("initial Offset = %d, want 0", msg.Offset)
			}
			if msg.PayloadSize() != len(tc.key)+len(tc.value) {
				t.Errorf("PayloadSize() = %d, want %d", msg.PayloadSize(), len(tc.key)+len(tc.value))
			}
		})
	}
}

func TestNewMessageDefensiveCopy(t *testing.T) {
	origKey := []byte("user.login")
	origVal := []byte("hello")

	msg, err := New(origKey, origVal)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	// Mutate original slices after creating Message
	origKey[0] = 'X'
	origVal[0] = 'Y'

	if !bytes.Equal(msg.Key, []byte("user.login")) {
		t.Errorf("msg.Key was mutated externally: got %q", msg.Key)
	}
	if !bytes.Equal(msg.Value, []byte("hello")) {
		t.Errorf("msg.Value was mutated externally: got %q", msg.Value)
	}
}

func TestMessageValidateDirectly(t *testing.T) {
	oversized := Message{
		Key:    make([]byte, config.MaxPayloadSize),
		Value:  []byte{0x01},
		Offset: 42,
	}
	if err := oversized.Validate(); !errors.Is(err, ErrMessageTooLarge) {
		t.Fatalf("Validate() error = %v, want %v", err, ErrMessageTooLarge)
	}

	valid := Message{
		Key:    []byte("k"),
		Value:  []byte("v"),
		Offset: 42,
	}
	if err := valid.Validate(); err != nil {
		t.Fatalf("Validate() unexpected error: %v", err)
	}
}
