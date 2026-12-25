package consumer

import "errors"

var (
	ErrInvalidAck     = errors.New("ack does not match current offset")
	ErrOffsetOverflow = errors.New("offset overflow")
)

// ResolveOffset determines the starting offset for a consumer.
// A custom offset takes priority over the stored offset.
func ResolveOffset(c *Consumer, requestedOffset *uint32) (uint32, error) {
	if c == nil {
		return 0, ErrNilConsumer
	}

	// A custom offset overrides the stored offset.
	if requestedOffset != nil {
		c.mu.Lock()
		defer c.mu.Unlock()

		c.metadata.Offset = *requestedOffset
		return *requestedOffset, nil
	}

	// Otherwise, resume from the stored offset.
	c.mu.RLock()
	defer c.mu.RUnlock()

	return c.metadata.Offset, nil
}

// Commit accepts an ACK if it is not older than the consumer's current offset.
// Higher offsets are valid because messages may have been filtered by prefix.
// After a successful ACK, the stored offset becomes acknowledgedOffset + 1.
func Commit(c *Consumer, acknowledgedOffset uint32) error {
	if c == nil {
		return ErrNilConsumer
	}

	c.mu.Lock()
	defer c.mu.Unlock()

	// Reject past or duplicate ACKs.
	// Higher offsets are valid because messages may have been filtered by prefix.
	if acknowledgedOffset < c.metadata.Offset {
		return ErrInvalidAck
	}

	// Prevent uint32 overflow when calculating the next offset.
	if acknowledgedOffset == ^uint32(0) {
		return ErrOffsetOverflow
	}

	c.metadata.Offset = acknowledgedOffset + 1

	return nil
}
