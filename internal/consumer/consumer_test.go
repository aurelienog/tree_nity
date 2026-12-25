package consumer

import (
	"sync"
	"testing"
	"time"
)

func TestNewConsumer(t *testing.T) {
	c := NewConsumer(Metadata{})

	if c == nil {
		t.Fatal("NewConsumer() returned nil")
	}

	if c.IsConnected() {
		t.Error("NewConsumer() should initialize consumer as disconnected")
	}

	if !c.GetLastSeen().IsZero() {
		t.Error("LastSeen should be zero before connection")
	}

	if !c.GetConnectedAt().IsZero() {
		t.Error("ConnectedAt should be zero before connection")
	}
}

func TestSetConnectedInitializesTimestamps(t *testing.T) {
	c := NewConsumer(Metadata{})

	before := time.Now()
	c.SetConnected(true)
	after := time.Now()

	if !c.IsConnected() {
		t.Error("Consumer should be connected")
	}

	connectedAt := c.GetConnectedAt()
	lastSeen := c.GetLastSeen()

	if connectedAt.Before(before) || connectedAt.After(after) {
		t.Error("ConnectedAt was not initialized correctly")
	}

	if lastSeen.Before(before) || lastSeen.After(after) {
		t.Error("LastSeen was not initialized correctly")
	}
}

func TestIsConnected(t *testing.T) {
	c := NewConsumer(Metadata{})

	if c.IsConnected() {
		t.Error("New consumer should be disconnected")
	}

	c.SetConnected(true)

	if !c.IsConnected() {
		t.Error("IsConnected() = false, want true")
	}

	c.SetConnected(false)

	if c.IsConnected() {
		t.Error("IsConnected() = true, want false")
	}
}

func TestSetConnected(t *testing.T) {
	c := NewConsumer(Metadata{})

	c.SetConnected(false)

	if c.IsConnected() {
		t.Error("Consumer should be disconnected")
	}

	c.SetConnected(true)

	if !c.IsConnected() {
		t.Error("Consumer should be connected")
	}
}

func TestSetConnectedUpdatesLastSeen(t *testing.T) {
	c := NewConsumer(Metadata{})

	before := time.Now()
	c.SetConnected(true)

	lastSeen := c.GetLastSeen()

	if lastSeen.Before(before) {
		t.Error("SetConnected(true) did not initialize LastSeen")
	}
}

func TestUpdateLastSeen(t *testing.T) {
	c := NewConsumer(Metadata{})

	c.SetConnected(true)
	oldLastSeen := c.GetLastSeen()

	time.Sleep(10 * time.Millisecond)
	c.UpdateLastSeen()

	newLastSeen := c.GetLastSeen()

	if !newLastSeen.After(oldLastSeen) {
		t.Error("UpdateLastSeen() did not update LastSeen")
	}
}

func TestSetDisconnectedDoesNotUpdateLastSeen(t *testing.T) {
	c := NewConsumer(Metadata{})

	c.SetConnected(true)
	oldLastSeen := c.GetLastSeen()

	c.SetConnected(false)

	if !c.GetLastSeen().Equal(oldLastSeen) {
		t.Error("SetConnected(false) unexpectedly updated LastSeen")
	}
}

func TestReconnectUpdatesTimestamps(t *testing.T) {
	c := NewConsumer(Metadata{})

	c.SetConnected(true)
	firstConnectedAt := c.GetConnectedAt()

	c.SetConnected(false)

	time.Sleep(10 * time.Millisecond)

	beforeReconnect := time.Now()
	c.SetConnected(true)
	afterReconnect := time.Now()

	newConnectedAt := c.GetConnectedAt()

	if !newConnectedAt.After(firstConnectedAt) {
		t.Error("ConnectedAt should be updated after reconnection")
	}

	if newConnectedAt.Before(beforeReconnect) ||
		newConnectedAt.After(afterReconnect) {
		t.Error("ConnectedAt was not initialized correctly after reconnection")
	}
}

func TestGetOffset(t *testing.T) {
	metadata := Metadata{
		Offset: 10,
	}

	c := NewConsumer(metadata)

	if got := c.GetOffset(); got != 10 {
		t.Errorf("GetOffset() = %d, want 10", got)
	}
}

func TestUpdateOffset(t *testing.T) {
	c := NewConsumer(Metadata{
		Offset: 5,
	})

	c.UpdateOffset(10)

	if got := c.GetOffset(); got != 10 {
		t.Errorf("GetOffset() = %d, want 10", got)
	}
}

func TestUpdateSubscription(t *testing.T) {
	c := NewConsumer(Metadata{
		ClientID: "client_01",
		Topic:    "old_topic",
		Prefix:   "old",
		IPCPath:  "/tmp/old_fifo",
	})

	c.UpdateSubscription("new_topic", "new", "/tmp/new_fifo")

	if got := c.GetTopic(); got != "new_topic" {
		t.Errorf("GetTopic() = %q, want %q", got, "new_topic")
	}

	if got := c.GetPrefix(); got != "new" {
		t.Errorf("GetPrefix() = %q, want %q", got, "new")
	}

	if got := c.GetIPCPath(); got != "/tmp/new_fifo" {
		t.Errorf("GetIPCPath() = %q, want %q", got, "/tmp/new_fifo")
	}
}

func TestGetMetadataAfterUpdateSubscription(t *testing.T) {
	c := NewConsumer(Metadata{
		ClientID: "client_01",
		Topic:    "old_topic",
		Prefix:   "old",
		IPCPath:  "/tmp/old_fifo",
	})

	c.UpdateSubscription("new_topic", "new", "/tmp/new_fifo")

	got := c.GetMetadata()

	if got.Topic != "new_topic" {
		t.Errorf("Metadata.Topic = %q, want %q", got.Topic, "new_topic")
	}

	if got.Prefix != "new" {
		t.Errorf("Metadata.Prefix = %q, want %q", got.Prefix, "new")
	}

	if got.IPCPath != "/tmp/new_fifo" {
		t.Errorf("Metadata.IPCPath = %q, want %q", got.IPCPath, "/tmp/new_fifo")
	}
}

func TestUpdateSubscriptionConcurrentAccess(t *testing.T) {
	c := NewConsumer(Metadata{
		ClientID: "client_01",
		Topic:    "topic",
		Prefix:   "prefix",
		IPCPath:  "/tmp/fifo",
	})

	var wg sync.WaitGroup

	for i := 0; i < 10; i++ {
		wg.Add(1)

		go func(i int) {
			defer wg.Done()

			c.UpdateSubscription(
				"topic",
				"prefix",
				"/tmp/fifo",
			)

			c.GetMetadata()
			c.GetTopic()
			c.GetPrefix()
			c.GetIPCPath()
			c.GetClientID()
		}(i)
	}

	wg.Wait()
}
