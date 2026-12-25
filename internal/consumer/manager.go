package consumer

import (
	"errors"
	"sync"

	"tree_nity/internal/structures"
)

var (
	ErrConsumerAlreadyExists = errors.New("consumer already exists")
	ErrConsumerNotFound      = errors.New("consumer not found")
	ErrNilConsumer           = errors.New("consumer cannot be nil")
)

// ConsumerManager manages all registered consumers.
type ConsumerManager struct {
	consumers *structures.HashMap
	mu        sync.RWMutex
}

// NewConsumerManager creates and initializes a ConsumerManager.
func NewConsumerManager() *ConsumerManager {
	return &ConsumerManager{
		consumers: structures.NewHashMap(10),
	}
}

// Register adds a consumer to the manager.
func (m *ConsumerManager) Register(c *Consumer) error {
	if c == nil {
		return ErrNilConsumer
	}

	if err := c.Validate(); err != nil {
		return err
	}

	clientID := c.GetClientID()

	m.mu.Lock()
	defer m.mu.Unlock()

	if m.consumers.Contains(clientID) {
		return ErrConsumerAlreadyExists
	}

	m.consumers.Insert(clientID, c)

	return nil
}

// Get retrieves a consumer by its ID.
func (m *ConsumerManager) Get(clientID string) (*Consumer, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()

	entry := m.consumers.Get(clientID)

	if entry == nil {
		return nil, ErrConsumerNotFound
	}

	c, ok := entry.Value.(*Consumer)
	if !ok {
		return nil, ErrConsumerNotFound
	}

	return c, nil
}

// Unregister removes a consumer from the manager.
func (m *ConsumerManager) Unregister(clientID string) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	if !m.consumers.Contains(clientID) {
		return ErrConsumerNotFound
	}

	m.consumers.Delete(clientID)

	return nil
}

// Count returns the number of registered consumers.
func (m *ConsumerManager) Count() int {
	m.mu.RLock()
	defer m.mu.RUnlock()

	return m.consumers.Size
}

// All returns all registered consumers.
func (m *ConsumerManager) All() []*Consumer {
	m.mu.RLock()
	defer m.mu.RUnlock()

	consumers := make([]*Consumer, 0, m.consumers.Size)

	for _, bucket := range m.consumers.Buckets {
		current := bucket

		for current != nil {
			if c, ok := current.Value.(*Consumer); ok {
				consumers = append(consumers, c)
			}

			current = current.Next
		}
	}

	return consumers
}
