package structures

type TrieNode struct {
	Children *HashMap
	IsEnd    bool
}

type Trie struct {
	Root *TrieNode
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
		IsEnd:    false,
	}

	return &Trie{
		Root: root,
	}
}

// Insert adds a prefix to the Trie.
func (t *Trie) Insert(prefix string) {
	if t == nil || t.Root == nil {
		return
	}

	current := t.Root

	for _, char := range prefix {
		key := string(char)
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
				IsEnd:    false,
			}

			current.Children.Insert(key, child)
			current = child
		}
	}

	current.IsEnd = true
}

// Search checks if a complete prefix exists in the Trie.
func (t *Trie) Search(prefix string) bool {
	if t == nil || t.Root == nil {
		return false
	}

	current := t.Root

	for _, char := range prefix {
		entry := current.Children.Get(string(char))

		if entry == nil {
			return false
		}

		child, ok := entry.Value.(*TrieNode)
		if !ok {
			return false
		}

		current = child
	}

	return current.IsEnd
}

// StartsWith checks if the Trie contains a path
// matching the given prefix.
func (t *Trie) StartsWith(prefix string) bool {
	if t == nil || t.Root == nil {
		return false
	}

	current := t.Root

	for _, char := range prefix {
		entry := current.Children.Get(string(char))

		if entry == nil {
			return false
		}

		child, ok := entry.Value.(*TrieNode)
		if !ok {
			return false
		}

		current = child
	}

	return true
}

// Delete removes a prefix and prunes unnecessary nodes.
func (t *Trie) Delete(prefix string) {
	if t == nil || t.Root == nil {
		return
	}

	current := t.Root
	path := []TriePath{}

	// Find the prefix and save the traversal path.
	for _, char := range prefix {
		key := string(char)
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

	// Only delete if the prefix was previously inserted.
	if !current.IsEnd {
		return
	}

	// Remove the end-of-prefix marker.
	current.IsEnd = false

	// Prune unnecessary nodes from bottom to top.
	for i := len(path) - 1; i >= 0; i-- {
		step := path[i]

		// Stop if the node is still needed.
		if step.Child.IsEnd || step.Child.Children.Size > 0 {
			break
		}

		step.Parent.Children.Delete(step.Key)
	}
}
