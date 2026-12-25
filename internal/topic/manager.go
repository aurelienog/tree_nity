package topic

import "sync"

// Manager manages the lifecycle of all topics on the server.
type Manager struct {
	mu        sync.RWMutex
	topics    map[string]*Topic
	order     []string // preserves deterministic creation order for "list"
	onMessage MessageHandler
}

// NewManager creates a new Topic Manager.
// onMessage is called by each topic worker whenever a new message is stored.
func NewManager(onMessage MessageHandler) *Manager {
	return &Manager{
		topics:    make(map[string]*Topic),
		order:     make([]string, 0),
		onMessage: onMessage,
	}
}

// Create validates name, ensures no duplicate exists, and starts a dedicated goroutine for the topic.
func (m *Manager) Create(name string) (*Topic, error) {
	if err := ValidateName(name); err != nil {
		return nil, err
	}

	m.mu.Lock()
	defer m.mu.Unlock()

	if _, exists := m.topics[name]; exists {
		return nil, ErrTopicExists
	}

	t, err := NewTopic(name, m.onMessage)
	if err != nil {
		return nil, err
	}

	m.topics[name] = t
	m.order = append(m.order, name)
	return t, nil
}

// Get retrieves an existing topic by name.
func (m *Manager) Get(name string) (*Topic, error) {
	if err := ValidateName(name); err != nil {
		return nil, err
	}

	m.mu.RLock()
	defer m.mu.RUnlock()

	t, exists := m.topics[name]
	if !exists {
		return nil, ErrTopicNotFound
	}
	return t, nil
}

// Exists reports whether a topic with the given name exists.
func (m *Manager) Exists(name string) bool {
	m.mu.RLock()
	defer m.mu.RUnlock()
	_, exists := m.topics[name]
	return exists
}

// List returns all topic names in deterministic creation order.
func (m *Manager) List() []string {
	m.mu.RLock()
	defer m.mu.RUnlock()

	out := make([]string, len(m.order))
	copy(out, m.order)
	return out
}

// Close shuts down all topic worker goroutines cleanly.
func (m *Manager) Close() {
	m.mu.RLock()
	all := make([]*Topic, 0, len(m.topics))
	for _, t := range m.topics {
		all = append(all, t)
	}
	m.mu.RUnlock()

	for _, t := range all {
		t.Close()
	}
}
