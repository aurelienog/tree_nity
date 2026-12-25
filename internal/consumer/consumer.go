package consumer

import (
	"sync"
	"time"
)

// ConsumerStatus represents the current state of a consumer.
type ConsumerStatus uint8

const (
	ConsumerDisconnected ConsumerStatus = iota
	ConsumerConnected
)

// Consumer represents a client subscribed to a topic.
type Consumer struct {
	Metadata Metadata

	Status      ConsumerStatus
	LastSeen    time.Time
	ConnectedAt time.Time

	mu sync.RWMutex
}

// NewConsumer creates a new consumer with the provided metadata.
func NewConsumer(metadata Metadata) *Consumer {
	now := time.Now()

	return &Consumer{
		Metadata:    metadata,
		Status:      ConsumerConnected,
		LastSeen:    now,
		ConnectedAt: now,
	}
}

// IsConnected checks whether the consumer is currently connected.
func (c *Consumer) IsConnected() bool {
	c.mu.RLock()
	defer c.mu.RUnlock()

	return c.Status == ConsumerConnected
}

// SetConnected updates the connection status of the consumer.
func (c *Consumer) SetConnected(connected bool) {
	c.mu.Lock()
	defer c.mu.Unlock()

	if connected {
		c.Status = ConsumerConnected
		c.LastSeen = time.Now()
		return
	}

	c.Status = ConsumerDisconnected
}

// UpdateLastSeen updates the last activity timestamp.
func (c *Consumer) UpdateLastSeen() {
	c.mu.Lock()
	defer c.mu.Unlock()

	c.LastSeen = time.Now()
}
