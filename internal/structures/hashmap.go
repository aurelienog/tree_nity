package structures

// Entry represents an element stored in the HashMap.
type Entry struct {
	Key   string
	Value interface{}
	Next  *Entry
}

// HashMap represents our custom hash table.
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
	hash := 0

	for _, char := range key {
		hash = (hash*31 + int(char)) % capacity
	}

	return hash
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

	newEntry := &Entry{
		Key:   key,
		Value: value,
		Next:  h.Buckets[index],
	}

	h.Buckets[index] = newEntry
	h.Size++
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
