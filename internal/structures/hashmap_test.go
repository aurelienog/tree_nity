package structures

import (
	"fmt"
	"testing"
)

func TestNewHashMap(t *testing.T) {
	h := NewHashMap(5)

	if h.Capacity != 5 {
		t.Errorf("expected capacity 5, got %d", h.Capacity)
	}

	if h.Size != 0 {
		t.Errorf("expected size 0, got %d", h.Size)
	}

	if len(h.Buckets) != 5 {
		t.Errorf("expected 5 buckets, got %d", len(h.Buckets))
	}
}

func TestNewHashMapInvalidCapacity(t *testing.T) {
	h := NewHashMap(0)

	if h.Capacity != 10 {
		t.Errorf("expected default capacity 10, got %d", h.Capacity)
	}

	h = NewHashMap(-5)

	if h.Capacity != 10 {
		t.Errorf("expected default capacity 10, got %d", h.Capacity)
	}
}

func TestInsertAndGet(t *testing.T) {
	h := NewHashMap(10)

	h.Insert("name", "Alice")

	entry := h.Get("name")

	if entry == nil {
		t.Fatal("expected entry to exist")
	}

	if entry.Value != "Alice" {
		t.Errorf("expected value Alice, got %v", entry.Value)
	}

	if h.Size != 1 {
		t.Errorf("expected size 1, got %d", h.Size)
	}
}

func TestGetNonExistentKey(t *testing.T) {
	h := NewHashMap(10)

	entry := h.Get("missing")

	if entry != nil {
		t.Error("expected nil for non-existent key")
	}
}

func TestInsertDuplicateKey(t *testing.T) {
	h := NewHashMap(10)

	h.Insert("name", "Alice")
	h.Insert("name", "Bob")

	entry := h.Get("name")

	if entry == nil {
		t.Fatal("expected entry to exist")
	}

	if entry.Value != "Bob" {
		t.Errorf("expected value Bob, got %v", entry.Value)
	}

	if h.Size != 1 {
		t.Errorf("expected size 1, got %d", h.Size)
	}
}

func TestInsertCollision(t *testing.T) {
	h := NewHashMap(1)

	h.Insert("first", 1)
	h.Insert("second", 2)
	h.Insert("third", 3)

	if h.Size != 3 {
		t.Errorf("expected size 3, got %d", h.Size)
	}

	tests := []struct {
		key      string
		expected int
	}{
		{"first", 1},
		{"second", 2},
		{"third", 3},
	}

	for _, test := range tests {
		entry := h.Get(test.key)

		if entry == nil {
			t.Errorf("expected key %s to exist", test.key)
			continue
		}

		if entry.Value != test.expected {
			t.Errorf("key %s: expected %d, got %v",
				test.key, test.expected, entry.Value)
		}
	}
}

func TestDelete(t *testing.T) {
	h := NewHashMap(10)

	h.Insert("name", "Alice")
	h.Insert("age", 25)

	h.Delete("name")

	if h.Get("name") != nil {
		t.Error("expected name to be deleted")
	}

	if h.Size != 1 {
		t.Errorf("expected size 1, got %d", h.Size)
	}
}

func TestDeleteNonExistentKey(t *testing.T) {
	h := NewHashMap(10)

	h.Insert("name", "Alice")

	h.Delete("missing")

	if h.Size != 1 {
		t.Errorf("expected size 1, got %d", h.Size)
	}
}

func TestDeleteCollision(t *testing.T) {
	h := NewHashMap(1)

	h.Insert("first", 1)
	h.Insert("second", 2)
	h.Insert("third", 3)

	// Delete the head of the linked list.
	h.Delete("third")

	// Delete a middle element.
	h.Delete("second")

	// Delete the last remaining element.
	h.Delete("first")

	if h.Size != 0 {
		t.Errorf("expected size 0, got %d", h.Size)
	}

	if h.Get("first") != nil ||
		h.Get("second") != nil ||
		h.Get("third") != nil {
		t.Error("expected all keys to be deleted")
	}
}

func TestContains(t *testing.T) {
	h := NewHashMap(10)

	h.Insert("name", "Alice")

	if !h.Contains("name") {
		t.Error("expected Contains to return true")
	}

	if h.Contains("missing") {
		t.Error("expected Contains to return false")
	}
}

func TestDeleteEmptyHashMap(t *testing.T) {
	h := NewHashMap(10)

	h.Delete("missing")

	if h.Size != 0 {
		t.Errorf("expected size 0, got %d", h.Size)
	}
}

func TestHashMapDynamicResize(t *testing.T) {
	h := NewHashMap(4)

	for i := 0; i < 100; i++ {
		h.Insert(fmt.Sprintf("client_%03d", i), i)
	}

	if h.Capacity <= 4 {
		t.Fatalf("expected HashMap capacity to grow beyond 4, got %d", h.Capacity)
	}
	if h.Size != 100 {
		t.Fatalf("expected size 100, got %d", h.Size)
	}
	for i := 0; i < 100; i++ {
		key := fmt.Sprintf("client_%03d", i)
		entry := h.Get(key)
		if entry == nil || entry.Value != i {
			t.Fatalf("Get(%q) = %v, want %d", key, entry, i)
		}
	}
}
