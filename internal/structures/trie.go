package structures

type TrieNode struct {
	Children *HashMap
	Clients  []string
}

type Trie struct {
	Root      *TrieNode
	Wildcards []string
}

type TriePath struct {
	Parent *TrieNode
	Key    string
	Child  *TrieNode
}

// NewTrie creates and initializes a new Trie.
func NewTrie() *Trie {
	root := &TrieNode{
		Children: NewHashMap(10),
		Clients:  make([]string, 0),
	}

	return &Trie{
		Root:      root,
		Wildcards: make([]string, 0),
	}
}

// Insert associates a client ID with a byte prefix.
func (t *Trie) Insert(prefix []byte, clientID string) {
	if t == nil || t.Root == nil || clientID == "" {
		return
	}

	// Empty prefixes are stored as wildcards.
	if len(prefix) == 0 {
		for _, id := range t.Wildcards {
			if id == clientID {
				return
			}
		}

		t.Wildcards = append(t.Wildcards, clientID)
		return
	}

	current := t.Root

	for i := 0; i < len(prefix); i++ {
		key := string([]byte{prefix[i]})
		entry := current.Children.Get(key)

		if entry != nil {
			child, ok := entry.Value.(*TrieNode)
			if !ok {
				return
			}

			current = child
		} else {
			child := &TrieNode{
				Children: NewHashMap(10),
				Clients:  make([]string, 0),
			}

			current.Children.Insert(key, child)
			current = child
		}
	}

	// Avoid duplicate client IDs for the same prefix.
	for _, id := range current.Clients {
		if id == clientID {
			return
		}
	}

	current.Clients = append(current.Clients, clientID)
}

// Match returns all client IDs whose prefixes match the message key.
func (t *Trie) Match(key []byte) []string {
	if t == nil || t.Root == nil {
		return nil
	}

	// Add wildcard consumers directly.
	matched := make([]string, 0, len(t.Wildcards))
	matched = append(matched, t.Wildcards...)

	current := t.Root

	for i := 0; i < len(key); i++ {
		childKey := string([]byte{key[i]})
		entry := current.Children.Get(childKey)

		if entry == nil {
			break
		}

		child, ok := entry.Value.(*TrieNode)
		if !ok {
			break
		}

		current = child

		// Collect clients associated with this prefix.
		matched = append(matched, current.Clients...)
	}

	return matched
}

// Delete removes a client from a prefix.
func (t *Trie) Delete(prefix []byte, clientID string) {
	if t == nil || t.Root == nil || clientID == "" {
		return
	}

	// Handle wildcard consumers separately.
	if len(prefix) == 0 {
		for i, id := range t.Wildcards {
			if id == clientID {
				t.Wildcards = append(
					t.Wildcards[:i],
					t.Wildcards[i+1:]...,
				)
				return
			}
		}

		return
	}

	current := t.Root
	path := make([]TriePath, 0, len(prefix))

	for i := 0; i < len(prefix); i++ {
		key := string([]byte{prefix[i]})
		entry := current.Children.Get(key)

		if entry == nil {
			return
		}

		child, ok := entry.Value.(*TrieNode)
		if !ok {
			return
		}

		path = append(path, TriePath{
			Parent: current,
			Key:    key,
			Child:  child,
		})

		current = child
	}

	// Remove only the specified client.
	for i, id := range current.Clients {
		if id == clientID {
			current.Clients = append(
				current.Clients[:i],
				current.Clients[i+1:]...,
			)
			break
		}
	}

	// Prune nodes that are no longer needed.
	for i := len(path) - 1; i >= 0; i-- {
		step := path[i]

		if len(step.Child.Clients) > 0 || step.Child.Children.Size > 0 {
			break
		}

		step.Parent.Children.Delete(step.Key)
	}
}
