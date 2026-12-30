package structures

// Entry represents an element stored in the HashMap.
type Entry struct {
	Key   string
	Value interface{}
	Next  *Entry
}

// HashMap represents our custom hash table with separate chaining and dynamic resizing.
type HashMap struct {
	Buckets  []*Entry
	Capacity int
	Size     int
}

func NewHashMap(capacity int) *HashMap {
	if capacity <= 0 {
		capacity = 10
	}
	return &HashMap{
		Buckets:  make([]*Entry, capacity),
		Capacity: capacity,
		Size:     0,
	}
}

func hash(key string, capacity int) int {
	h := uint32(0)
	for i := 0; i < len(key); i++ {
		h = h*31 + uint32(key[i])
	}
	return int(h % uint32(capacity))
}

func (h *HashMap) Insert(key string, value interface{}) {
	index := hash(key, h.Capacity)

	current := h.Buckets[index]
	for current != nil {
		if current.Key == key {
			current.Value = value
			return
		}
		current = current.Next
	}

	// Grow capacity when load factor exceeds 0.75.
	if h.Capacity > 1 && (h.Size+1)*4 > h.Capacity*3 {
		h.resize(h.Capacity * 2)
		index = hash(key, h.Capacity)
	}

	newEntry := &Entry{
		Key:   key,
		Value: value,
		Next:  h.Buckets[index],
	}

	h.Buckets[index] = newEntry
	h.Size++
}

func (h *HashMap) resize(newCapacity int) {
	newBuckets := make([]*Entry, newCapacity)
	for _, bucket := range h.Buckets {
		current := bucket
		for current != nil {
			next := current.Next
			idx := hash(current.Key, newCapacity)
			current.Next = newBuckets[idx]
			newBuckets[idx] = current
			current = next
		}
	}
	h.Buckets = newBuckets
	h.Capacity = newCapacity
}

func (h *HashMap) Get(key string) *Entry {
	index := hash(key, h.Capacity)

	current := h.Buckets[index]
	for current != nil {
		if current.Key == key {
			return current
		}
		current = current.Next
	}

	return nil
}

func (h *HashMap) Delete(key string) {
	index := hash(key, h.Capacity)

	current := h.Buckets[index]
	var prev *Entry

	for current != nil {
		if current.Key == key {
			if prev == nil {
				h.Buckets[index] = current.Next
			} else {
				prev.Next = current.Next
			}
			h.Size--
			return
		}
		prev = current
		current = current.Next
	}
}

func (h *HashMap) Contains(key string) bool {
	return h.Get(key) != nil
}

// ForEach invokes fn for every key-value pair currently stored in the HashMap.
func (h *HashMap) ForEach(fn func(key string, value interface{})) {
	for _, bucket := range h.Buckets {
		for current := bucket; current != nil; current = current.Next {
			fn(current.Key, current.Value)
		}
	}
}
