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
	metadata Metadata

	status      ConsumerStatus
	lastSeen    time.Time
	connectedAt time.Time

	mu sync.RWMutex
}

// NewConsumer creates a new consumer with the provided metadata.
func NewConsumer(metadata Metadata) *Consumer {
	return &Consumer{
		metadata: metadata,
		status:   ConsumerDisconnected,
	}
}

// IsConnected checks whether the consumer is currently connected.
func (c *Consumer) IsConnected() bool {
	c.mu.RLock()
	defer c.mu.RUnlock()

	return c.status == ConsumerConnected
}

// SetConnected updates the connection status of the consumer.
func (c *Consumer) SetConnected(connected bool) {
	c.mu.Lock()
	defer c.mu.Unlock()

	if connected {
		if c.status == ConsumerDisconnected {
			now := time.Now()
			c.connectedAt = now
			c.lastSeen = now
		}

		c.status = ConsumerConnected
		return
	}

	c.status = ConsumerDisconnected
}

// UpdateLastSeen updates the last activity timestamp.
func (c *Consumer) UpdateLastSeen() {
	c.mu.Lock()
	defer c.mu.Unlock()

	c.lastSeen = time.Now()
}

// GetOffset returns the current consumer offset.
func (c *Consumer) GetOffset() uint32 {
	c.mu.RLock()
	defer c.mu.RUnlock()

	return c.metadata.Offset
}

// UpdateOffset updates the consumer offset.
func (c *Consumer) UpdateOffset(offset uint32) {
	c.mu.Lock()
	defer c.mu.Unlock()

	c.metadata.Offset = offset
}

// GetClientID returns the consumer's unique identifier.
func (c *Consumer) GetClientID() string {
	c.mu.RLock()
	defer c.mu.RUnlock()

	return c.metadata.ClientID
}

// GetTopic returns the topic the consumer is subscribed to.
func (c *Consumer) GetTopic() string {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.metadata.Topic
}

// GetPrefix returns the consumer's key prefix.
func (c *Consumer) GetPrefix() string {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.metadata.Prefix
}

func (c *Consumer) GetIPCPath() string {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.metadata.IPCPath
}

// GetMetadata returns a copy of the consumer's metadata.
func (c *Consumer) GetMetadata() Metadata {
	c.mu.RLock()
	defer c.mu.RUnlock()

	return c.metadata
}

// GetLastSeen returns the time of the consumer's last activity.
func (c *Consumer) GetLastSeen() time.Time {
	c.mu.RLock()
	defer c.mu.RUnlock()

	return c.lastSeen
}

// GetConnectedAt returns the time when the consumer connected.
func (c *Consumer) GetConnectedAt() time.Time {
	c.mu.RLock()
	defer c.mu.RUnlock()

	return c.connectedAt
}

// Validate checks whether the consumer's metadata is valid.
func (c *Consumer) Validate() error {
	c.mu.RLock()
	defer c.mu.RUnlock()

	return c.metadata.Validate()
}

// UpdateSubscription updates the consumer's subscription information.
func (c *Consumer) UpdateSubscription(topic, prefix, ipcPath string) {
	c.mu.Lock()
	defer c.mu.Unlock()

	c.metadata.Topic = topic
	c.metadata.Prefix = prefix
	c.metadata.IPCPath = ipcPath
}
