package message

import (
	"errors"

	"tree_nity/internal/config"
)

// ErrMessageTooLarge is returned when len(Key) + len(Value) exceeds MaxPayloadSize (1024 bytes).
var ErrMessageTooLarge = errors.New("message payload exceeds 1024-byte limit")

// Message represents a single unit of data stored in a topic.
type Message struct {
	Key    []byte
	Value  []byte
	Offset uint32
}

// New validates and creates a Message with defensive copies of key and value.
func New(key, value []byte) (Message, error) {
	msg := Message{
		Key:   cloneBytes(key),
		Value: cloneBytes(value),
	}
	if err := msg.Validate(); err != nil {
		return Message{}, err
	}
	return msg, nil
}

// PayloadSize returns the combined byte length of Key and Value (excluding Offset/metadata).
func (m Message) PayloadSize() int {
	return len(m.Key) + len(m.Value)
}

// Validate checks that the message respects the subject size constraints.
func (m Message) Validate() error {
	if m.PayloadSize() > config.MaxPayloadSize {
		return ErrMessageTooLarge
	}
	return nil
}

func cloneBytes(src []byte) []byte {
	if len(src) == 0 {
		return []byte{}
	}
	dst := make([]byte, len(src))
	copy(dst, src)
	return dst
}
