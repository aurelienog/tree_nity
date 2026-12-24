package structures

import "testing"

func TestNewTrie(t *testing.T) {
	trie := NewTrie()

	if trie == nil {
		t.Fatal("NewTrie() returned nil")
	}

	if trie.Root == nil {
		t.Fatal("Trie root should not be nil")
	}

	if trie.Root.IsEnd {
		t.Error("Root should not be marked as end")
	}

	if trie.Root.Children.Size != 0 {
		t.Errorf("Expected 0 children, got %d", trie.Root.Children.Size)
	}
}

func TestInsertAndSearch(t *testing.T) {
	trie := NewTrie()

	trie.Insert("car")
	trie.Insert("cat")
	trie.Insert("dog")

	tests := []struct {
		prefix string
		want   bool
	}{
		{"car", true},
		{"cat", true},
		{"dog", true},
		{"ca", false},
		{"do", false},
		{"cow", false},
	}

	for _, test := range tests {
		got := trie.Search(test.prefix)

		if got != test.want {
			t.Errorf(
				"Search(%q) = %v, want %v",
				test.prefix,
				got,
				test.want,
			)
		}
	}
}

func TestInsertDuplicate(t *testing.T) {
	trie := NewTrie()

	trie.Insert("hello")
	trie.Insert("hello")
	trie.Insert("hello")

	if !trie.Search("hello") {
		t.Error("Expected 'hello' to exist after duplicate insertions")
	}
}

func TestSearchNonExistentPrefix(t *testing.T) {
	trie := NewTrie()

	trie.Insert("hello")

	if trie.Search("world") {
		t.Error("Search should return false for a non-existent prefix")
	}
}

func TestStartsWith(t *testing.T) {
	trie := NewTrie()

	trie.Insert("car")
	trie.Insert("dog")

	tests := []struct {
		prefix string
		want   bool
	}{
		{"ca", true},
		{"car", true},
		{"do", true},
		{"dog", true},
		{"c", true},
		{"d", true},
		{"z", false},
		{"cars", false},
	}

	for _, test := range tests {
		got := trie.StartsWith(test.prefix)

		if got != test.want {
			t.Errorf(
				"StartsWith(%q) = %v, want %v",
				test.prefix,
				got,
				test.want,
			)
		}
	}
}

func TestSharedPrefixes(t *testing.T) {
	trie := NewTrie()

	trie.Insert("car")
	trie.Insert("cart")
	trie.Insert("carbon")
	trie.Insert("cat")

	tests := []string{
		"car",
		"cart",
		"carbon",
		"cat",
	}

	for _, prefix := range tests {
		if !trie.Search(prefix) {
			t.Errorf("Expected prefix %q to exist", prefix)
		}
	}

	if trie.Search("ca") {
		t.Error("'ca' should not be marked as an inserted prefix")
	}

	if !trie.StartsWith("ca") {
		t.Error("Expected StartsWith('ca') to return true")
	}
}

func TestTrieDelete(t *testing.T) {
	trie := NewTrie()

	trie.Insert("hello")

	trie.Delete("hello")

	if trie.Search("hello") {
		t.Error("'hello' should not exist after deletion")
	}

	if trie.StartsWith("hello") {
		t.Error("The path for 'hello' should have been removed")
	}
}

func TestDeleteSharedPrefix(t *testing.T) {
	trie := NewTrie()

	trie.Insert("car")
	trie.Insert("cart")

	trie.Delete("car")

	if trie.Search("car") {
		t.Error("'car' should not be marked as an inserted prefix")
	}

	if !trie.Search("cart") {
		t.Error("'cart' should still exist after deleting 'car'")
	}

	if !trie.StartsWith("car") {
		t.Error("The shared path 'car' should still exist")
	}
}

func TestDeleteNonExistentPrefix(t *testing.T) {
	trie := NewTrie()

	trie.Insert("hello")

	trie.Delete("world")

	if !trie.Search("hello") {
		t.Error("Deleting a non-existent prefix should not affect existing prefixes")
	}
}

func TestDeletePartialPrefix(t *testing.T) {
	trie := NewTrie()

	trie.Insert("hello")

	trie.Delete("hel")

	if !trie.Search("hello") {
		t.Error("Deleting a non-terminal prefix should not remove 'hello'")
	}
}

func TestDeleteRepeatedly(t *testing.T) {
	trie := NewTrie()

	trie.Insert("hello")

	trie.Delete("hello")
	trie.Delete("hello")

	if trie.Search("hello") {
		t.Error("'hello' should not exist")
	}
}

func TestEmptyString(t *testing.T) {
	trie := NewTrie()

	// An empty string can be inserted as a prefix.
	trie.Insert("")

	if !trie.Search("") {
		t.Error("Search('') should return true after inserting an empty string")
	}

	if !trie.StartsWith("") {
		t.Error("StartsWith('') should return true")
	}

	trie.Delete("")

	if trie.Search("") {
		t.Error("Search('') should return false after deleting the empty string")
	}
}

func TestUnicodePrefix(t *testing.T) {
	trie := NewTrie()

	trie.Insert("café")
	trie.Insert("日本語")

	tests := []string{
		"café",
		"日本語",
	}

	for _, prefix := range tests {
		if !trie.Search(prefix) {
			t.Errorf("Expected Unicode prefix %q to exist", prefix)
		}
	}
}

func TestDeleteOneOfSeveralPrefixes(t *testing.T) {
	trie := NewTrie()

	trie.Insert("car")
	trie.Insert("cat")
	trie.Insert("dog")

	trie.Delete("car")

	if trie.Search("car") {
		t.Error("'car' should have been deleted")
	}

	if !trie.Search("cat") {
		t.Error("'cat' should still exist")
	}

	if !trie.Search("dog") {
		t.Error("'dog' should still exist")
	}
}
