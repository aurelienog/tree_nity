package consumer

import (
	"errors"
	"fmt"
	"sync"
	"testing"
)

func createTestConsumer(clientID, topic string) *Consumer {
	metadata := Metadata{
		ClientID: clientID,
		Topic:    topic,
		Offset:   0,
		Prefix:   "",
		IPCPath:  "/tmp/" + clientID,
	}

	return NewConsumer(metadata)
}

func TestNewConsumerManager(t *testing.T) {
	manager := NewConsumerManager()

	if manager == nil {
		t.Fatal("NewConsumerManager() returned nil")
	}

	if manager.consumers == nil {
		t.Fatal("ConsumerManager HashMap was not initialized")
	}

	if manager.Count() != 0 {
		t.Errorf("Count() = %d, want 0", manager.Count())
	}
}

func TestRegisterConsumer(t *testing.T) {
	manager := NewConsumerManager()
	c := createTestConsumer("client_01", "orders")

	err := manager.Register(c)
	if err != nil {
		t.Fatalf("Register() returned unexpected error: %v", err)
	}

	if manager.Count() != 1 {
		t.Errorf("Count() = %d, want 1", manager.Count())
	}
}

func TestRegisterNilConsumer(t *testing.T) {
	manager := NewConsumerManager()

	err := manager.Register(nil)

	if err == nil {
		t.Fatal("Register(nil) expected an error, got nil")
	}
}

func TestRegisterInvalidMetadata(t *testing.T) {
	manager := NewConsumerManager()

	c := createTestConsumer("", "orders")

	err := manager.Register(c)

	if !errors.Is(err, ErrInvalidClientID) {
		t.Errorf("Register() error = %v, want %v", err, ErrInvalidClientID)
	}

	if manager.Count() != 0 {
		t.Errorf("Count() = %d, want 0", manager.Count())
	}
}

func TestRegisterDuplicateConsumer(t *testing.T) {
	manager := NewConsumerManager()

	first := createTestConsumer("client_01", "orders")
	second := createTestConsumer("client_01", "payments")

	if err := manager.Register(first); err != nil {
		t.Fatalf("First Register() returned unexpected error: %v", err)
	}

	err := manager.Register(second)

	if !errors.Is(err, ErrConsumerAlreadyExists) {
		t.Errorf("Register() error = %v, want %v", err, ErrConsumerAlreadyExists)
	}

	if manager.Count() != 1 {
		t.Errorf("Count() = %d, want 1", manager.Count())
	}
}

func TestGetConsumer(t *testing.T) {
	manager := NewConsumerManager()
	expected := createTestConsumer("client_01", "orders")

	if err := manager.Register(expected); err != nil {
		t.Fatalf("Register() returned unexpected error: %v", err)
	}

	actual, err := manager.Get("client_01")

	if err != nil {
		t.Fatalf("Get() returned unexpected error: %v", err)
	}

	if actual != expected {
		t.Error("Get() did not return the expected consumer")
	}
}

func TestGetNonExistentConsumer(t *testing.T) {
	manager := NewConsumerManager()

	c, err := manager.Get("unknown")

	if !errors.Is(err, ErrConsumerNotFound) {
		t.Errorf("Get() error = %v, want %v", err, ErrConsumerNotFound)
	}

	if c != nil {
		t.Error("Get() returned a consumer, want nil")
	}
}

func TestUnregisterConsumer(t *testing.T) {
	manager := NewConsumerManager()
	c := createTestConsumer("client_01", "orders")

	if err := manager.Register(c); err != nil {
		t.Fatalf("Register() returned unexpected error: %v", err)
	}

	err := manager.Unregister("client_01")

	if err != nil {
		t.Fatalf("Unregister() returned unexpected error: %v", err)
	}

	if manager.Count() != 0 {
		t.Errorf("Count() = %d, want 0", manager.Count())
	}

	_, err = manager.Get("client_01")

	if !errors.Is(err, ErrConsumerNotFound) {
		t.Errorf("Get() error = %v, want %v", err, ErrConsumerNotFound)
	}
}

func TestUnregisterNonExistentConsumer(t *testing.T) {
	manager := NewConsumerManager()

	err := manager.Unregister("unknown")

	if !errors.Is(err, ErrConsumerNotFound) {
		t.Errorf("Unregister() error = %v, want %v", err, ErrConsumerNotFound)
	}
}

func TestCountConsumers(t *testing.T) {
	manager := NewConsumerManager()

	consumers := []*Consumer{
		createTestConsumer("client_01", "orders"),
		createTestConsumer("client_02", "payments"),
		createTestConsumer("client_03", "notifications"),
	}

	for _, c := range consumers {
		if err := manager.Register(c); err != nil {
			t.Fatalf("Register() returned unexpected error: %v", err)
		}
	}

	if manager.Count() != 3 {
		t.Errorf("Count() = %d, want 3", manager.Count())
	}
}

func TestConcurrentRegister(t *testing.T) {
	manager := NewConsumerManager()

	const numberOfConsumers = 100

	var wg sync.WaitGroup

	for i := 0; i < numberOfConsumers; i++ {
		wg.Add(1)

		go func(id int) {
			defer wg.Done()

			clientID := fmt.Sprintf("client_%03d", id)
			c := createTestConsumer(clientID, "orders")

			if err := manager.Register(c); err != nil {
				t.Errorf("Register() failed: %v", err)
			}
		}(i)
	}

	wg.Wait()

	if manager.Count() != numberOfConsumers {
		t.Errorf("Count() = %d, want %d", manager.Count(), numberOfConsumers)
	}
}

func TestConcurrentGet(t *testing.T) {
	manager := NewConsumerManager()

	c := createTestConsumer("client_01", "orders")

	if err := manager.Register(c); err != nil {
		t.Fatalf("Register() returned unexpected error: %v", err)
	}

	var wg sync.WaitGroup

	for i := 0; i < 100; i++ {
		wg.Add(1)

		go func() {
			defer wg.Done()

			found, err := manager.Get("client_01")

			if err != nil {
				t.Errorf("Get() returned unexpected error: %v", err)
			}

			if found != c {
				t.Error("Get() returned an unexpected consumer")
			}
		}()
	}

	wg.Wait()
}

func TestAllConsumersEmpty(t *testing.T) {
	manager := NewConsumerManager()

	consumers := manager.All()

	if consumers == nil {
		t.Fatal("All() returned nil, want an empty slice")
	}

	if len(consumers) != 0 {
		t.Errorf("All() returned %d consumers, want 0", len(consumers))
	}
}

func TestAllConsumers(t *testing.T) {
	manager := NewConsumerManager()

	expected := []*Consumer{
		createTestConsumer("client_01", "orders"),
		createTestConsumer("client_02", "payments"),
		createTestConsumer("client_03", "notifications"),
	}

	for _, c := range expected {
		if err := manager.Register(c); err != nil {
			t.Fatalf("Register() returned unexpected error: %v", err)
		}
	}

	actual := manager.All()

	if len(actual) != len(expected) {
		t.Fatalf("All() returned %d consumers, want %d",
			len(actual), len(expected))
	}

	// Build a set of returned consumers to verify their identities.
	found := make(map[*Consumer]bool)

	for _, c := range actual {
		found[c] = true
	}

	for _, c := range expected {
		if !found[c] {
			t.Errorf("All() did not return consumer %s", c.GetClientID())
		}
	}
}

func TestAllConsumersAfterUnregister(t *testing.T) {
	manager := NewConsumerManager()

	first := createTestConsumer("client_01", "orders")
	second := createTestConsumer("client_02", "payments")

	if err := manager.Register(first); err != nil {
		t.Fatalf("Register() failed: %v", err)
	}

	if err := manager.Register(second); err != nil {
		t.Fatalf("Register() failed: %v", err)
	}

	if err := manager.Unregister("client_01"); err != nil {
		t.Fatalf("Unregister() failed: %v", err)
	}

	consumers := manager.All()

	if len(consumers) != 1 {
		t.Fatalf("All() returned %d consumers, want 1", len(consumers))
	}

	if consumers[0] != second {
		t.Error("All() returned an unexpected consumer")
	}
}
