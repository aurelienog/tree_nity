package structures

import (
	"fmt"
	"reflect"
	"testing"
)

func TestNewTrie(t *testing.T) {
	trie := NewTrie()

	if trie == nil {
		t.Fatal("NewTrie() returned nil")
	}

	if trie.Root == nil {
		t.Fatal("Trie root should not be nil")
	}

	if trie.Root.Children == nil {
		t.Fatal("Root children should not be nil")
	}

	if trie.Root.Children.Size != 0 {
		t.Errorf("Expected 0 children, got %d", trie.Root.Children.Size)
	}

	if len(trie.Root.Clients) != 0 {
		t.Errorf("Expected 0 root clients, got %d", len(trie.Root.Clients))
	}

	if len(trie.Wildcards) != 0 {
		t.Errorf("Expected 0 wildcards, got %d", len(trie.Wildcards))
	}
}

func TestInsertAndMatch(t *testing.T) {
	trie := NewTrie()

	trie.Insert([]byte("car"), "client_01")
	trie.Insert([]byte("cat"), "client_02")
	trie.Insert([]byte("dog"), "client_03")

	tests := []struct {
		key  []byte
		want []string
	}{
		{[]byte("car"), []string{"client_01"}},
		{[]byte("cart"), []string{"client_01"}},
		{[]byte("cat"), []string{"client_02"}},
		{[]byte("dog"), []string{"client_03"}},
		{[]byte("cow"), []string{}},
		{[]byte("ca"), []string{}},
	}

	for _, test := range tests {
		got := trie.Match(test.key)

		if !reflect.DeepEqual(got, test.want) {
			t.Errorf(
				"Match(%q) = %v, want %v",
				test.key,
				got,
				test.want,
			)
		}
	}
}

func TestInsertDuplicateClient(t *testing.T) {
	trie := NewTrie()

	trie.Insert([]byte("hello"), "client_01")
	trie.Insert([]byte("hello"), "client_01")
	trie.Insert([]byte("hello"), "client_01")

	got := trie.Match([]byte("hello"))
	want := []string{"client_01"}

	if !reflect.DeepEqual(got, want) {
		t.Errorf("Match() = %v, want %v", got, want)
	}
}

func TestMultipleClientsSamePrefix(t *testing.T) {
	trie := NewTrie()

	trie.Insert([]byte("user"), "client_01")
	trie.Insert([]byte("user"), "client_02")
	trie.Insert([]byte("user"), "client_03")

	got := trie.Match([]byte("user.login"))

	want := []string{
		"client_01",
		"client_02",
		"client_03",
	}

	if !reflect.DeepEqual(got, want) {
		t.Errorf("Match() = %v, want %v", got, want)
	}
}

func TestMatchMultiplePrefixes(t *testing.T) {
	trie := NewTrie()

	trie.Insert([]byte("u"), "client_01")
	trie.Insert([]byte("user"), "client_02")
	trie.Insert([]byte("user.login"), "client_03")

	got := trie.Match([]byte("user.login.success"))

	want := []string{
		"client_01",
		"client_02",
		"client_03",
	}

	if !reflect.DeepEqual(got, want) {
		t.Errorf("Match() = %v, want %v", got, want)
	}
}

func TestMatchNonExistentPrefix(t *testing.T) {
	trie := NewTrie()

	trie.Insert([]byte("hello"), "client_01")

	got := trie.Match([]byte("world"))

	if len(got) != 0 {
		t.Errorf("Expected no matches, got %v", got)
	}
}

func TestMatchPartialKey(t *testing.T) {
	trie := NewTrie()

	trie.Insert([]byte("hello"), "client_01")

	got := trie.Match([]byte("hel"))

	if len(got) != 0 {
		t.Errorf("Expected no matches, got %v", got)
	}
}

func TestMatchEmptyKey(t *testing.T) {
	trie := NewTrie()

	trie.Insert([]byte("hello"), "client_01")

	got := trie.Match([]byte{})

	if len(got) != 0 {
		t.Errorf("Expected no matches, got %v", got)
	}
}

func TestWildcardPrefix(t *testing.T) {
	trie := NewTrie()

	trie.Insert([]byte{}, "client_01")
	trie.Insert([]byte("user"), "client_02")

	tests := []struct {
		key  []byte
		want []string
	}{
		{
			key:  []byte("user.login"),
			want: []string{"client_01", "client_02"},
		},
		{
			key:  []byte("payment"),
			want: []string{"client_01"},
		},
		{
			key:  []byte{},
			want: []string{"client_01"},
		},
	}

	for _, test := range tests {
		got := trie.Match(test.key)

		if !reflect.DeepEqual(got, test.want) {
			t.Errorf(
				"Match(%q) = %v, want %v",
				test.key,
				got,
				test.want,
			)
		}
	}
}

func TestDuplicateWildcard(t *testing.T) {
	trie := NewTrie()

	trie.Insert([]byte{}, "client_01")
	trie.Insert([]byte{}, "client_01")

	if len(trie.Wildcards) != 1 {
		t.Errorf("Expected 1 wildcard, got %d", len(trie.Wildcards))
	}
}

func TestBinaryKeys(t *testing.T) {
	trie := NewTrie()

	prefix := []byte{0xFF, 0x00, 0xFE}
	key := []byte{0xFF, 0x00, 0xFE, 0x01, 0x02}

	trie.Insert(prefix, "client_01")

	got := trie.Match(key)
	want := []string{"client_01"}

	if !reflect.DeepEqual(got, want) {
		t.Errorf("Match() = %v, want %v", got, want)
	}
}

func TestBinaryKeyMismatch(t *testing.T) {
	trie := NewTrie()

	trie.Insert([]byte{0xFF, 0x00}, "client_01")

	got := trie.Match([]byte{0xFF, 0x01})

	if len(got) != 0 {
		t.Errorf("Expected no matches, got %v", got)
	}
}

func TestUnicodeBytes(t *testing.T) {
	trie := NewTrie()

	trie.Insert([]byte("café"), "client_01")
	trie.Insert([]byte("日本語"), "client_02")

	tests := []struct {
		key  []byte
		want []string
	}{
		{[]byte("café au lait"), []string{"client_01"}},
		{[]byte("日本語テスト"), []string{"client_02"}},
	}

	for _, test := range tests {
		got := trie.Match(test.key)

		if !reflect.DeepEqual(got, test.want) {
			t.Errorf("Match(%q) = %v, want %v", test.key, got, test.want)
		}
	}
}

func TestDeleteClient(t *testing.T) {
	trie := NewTrie()

	trie.Insert([]byte("hello"), "client_01")

	trie.Delete([]byte("hello"), "client_01")

	got := trie.Match([]byte("hello"))

	if len(got) != 0 {
		t.Errorf("Expected no matches after deletion, got %v", got)
	}
}

func TestDeleteOneOfSeveralClients(t *testing.T) {
	trie := NewTrie()

	trie.Insert([]byte("hello"), "client_01")
	trie.Insert([]byte("hello"), "client_02")

	trie.Delete([]byte("hello"), "client_01")

	got := trie.Match([]byte("hello"))
	want := []string{"client_02"}

	if !reflect.DeepEqual(got, want) {
		t.Errorf("Match() = %v, want %v", got, want)
	}
}

func TestDeleteSharedPrefix(t *testing.T) {
	trie := NewTrie()

	trie.Insert([]byte("car"), "client_01")
	trie.Insert([]byte("cart"), "client_02")

	trie.Delete([]byte("car"), "client_01")

	got := trie.Match([]byte("cart"))
	want := []string{"client_02"}

	if !reflect.DeepEqual(got, want) {
		t.Errorf("Match() = %v, want %v", got, want)
	}
}

func TestDeleteWildcard(t *testing.T) {
	trie := NewTrie()

	trie.Insert([]byte{}, "client_01")
	trie.Insert([]byte{}, "client_02")

	trie.Delete([]byte{}, "client_01")

	got := trie.Match([]byte("anything"))
	want := []string{"client_02"}

	if !reflect.DeepEqual(got, want) {
		t.Errorf("Match() = %v, want %v", got, want)
	}
}

func TestDeleteNonExistentClient(t *testing.T) {
	trie := NewTrie()

	trie.Insert([]byte("hello"), "client_01")

	trie.Delete([]byte("hello"), "client_02")

	got := trie.Match([]byte("hello"))
	want := []string{"client_01"}

	if !reflect.DeepEqual(got, want) {
		t.Errorf("Match() = %v, want %v", got, want)
	}
}

func TestTrieLargeScale(t *testing.T) {
	trie := NewTrie()

	const total = 1000
	for i := 0; i < total; i++ {
		prefix := fmt.Sprintf("service.%04d.event", i)
		clientID := fmt.Sprintf("client_%04d", i)
		trie.Insert([]byte(prefix), clientID)
	}
	trie.Insert([]byte{}, "wildcard_all")

	// Exact and prefix match on the last inserted entry + wildcard
	got := trie.Match([]byte("service.0999.event.created"))
	want := []string{"wildcard_all", "client_0999"}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("Match(large-scale) = %v, want %v", got, want)
	}

	// Non-matching key should return ONLY wildcard
	got = trie.Match([]byte("unknown.topic.key"))
	want = []string{"wildcard_all"}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("Match(unmatched) = %v, want %v", got, want)
	}

	// Delete half of the entries and verify remaining ones still match
	for i := 0; i < total/2; i++ {
		prefix := fmt.Sprintf("service.%04d.event", i)
		clientID := fmt.Sprintf("client_%04d", i)
		trie.Delete([]byte(prefix), clientID)
	}

	got = trie.Match([]byte("service.0001.event.x"))
	if !reflect.DeepEqual(got, []string{"wildcard_all"}) {
		t.Fatalf("deleted entry still matched: %v", got)
	}

	got = trie.Match([]byte("service.0750.event.x"))
	if !reflect.DeepEqual(got, []string{"wildcard_all", "client_0750"}) {
		t.Fatalf("remaining entry failed to match: %v", got)
	}
}
