package consumer

import (
	"errors"
	"sync"

	"tree_nity/internal/structures"
)

var (
	ErrInvalidPrefixClientID = errors.New("client ID cannot be empty")
)

// PrefixManager manages consumer subscriptions by key prefix.
type PrefixManager struct {
	trie *structures.Trie
	mu   sync.RWMutex
}

// NewPrefixManager creates and initializes a PrefixManager.
func NewPrefixManager() *PrefixManager {
	return &PrefixManager{
		trie: structures.NewTrie(),
	}
}

// Register associates a client ID with a prefix.
func (p *PrefixManager) Register(prefix string, clientID string) error {
	if clientID == "" {
		return ErrInvalidPrefixClientID
	}

	p.mu.Lock()
	defer p.mu.Unlock()

	p.trie.Insert([]byte(prefix), clientID)

	return nil
}

// Unregister removes a client ID from a prefix.
func (p *PrefixManager) Unregister(prefix string, clientID string) error {
	if clientID == "" {
		return ErrInvalidPrefixClientID
	}

	p.mu.Lock()
	defer p.mu.Unlock()

	p.trie.Delete([]byte(prefix), clientID)

	return nil
}

// Match returns all client IDs whose prefixes match the message key.
func (p *PrefixManager) Match(key []byte) []string {
	p.mu.RLock()
	defer p.mu.RUnlock()

	return p.trie.Match(key)
}
