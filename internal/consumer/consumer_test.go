package consumer

import (
	"testing"
	"time"
)

func TestNewConsumer(t *testing.T) {
	metadata := Metadata{
		ClientID: "client_01",
		Topic:    "orders",
		Offset:   0,
		Prefix:   "order",
		IPCPath:  "/tmp/client_01",
	}

	before := time.Now()
	c := NewConsumer(metadata)
	after := time.Now()

	if c == nil {
		t.Fatal("NewConsumer() returned nil")
	}

	if c.Metadata.ClientID != metadata.ClientID {
		t.Errorf("ClientID = %q, want %q", c.Metadata.ClientID, metadata.ClientID)
	}

	if c.Metadata.Topic != metadata.Topic {
		t.Errorf("Topic = %q, want %q", c.Metadata.Topic, metadata.Topic)
	}

	if c.Status != ConsumerConnected {
		t.Errorf("Status = %v, want ConsumerConnected", c.Status)
	}

	if c.LastSeen.Before(before) || c.LastSeen.After(after) {
		t.Error("LastSeen was not initialized correctly")
	}

	if c.ConnectedAt.Before(before) || c.ConnectedAt.After(after) {
		t.Error("ConnectedAt was not initialized correctly")
	}
}

func TestIsConnected(t *testing.T) {
	c := NewConsumer(Metadata{})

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

	if c.Status != ConsumerDisconnected {
		t.Errorf("Status = %v, want ConsumerDisconnected", c.Status)
	}

	c.SetConnected(true)

	if c.Status != ConsumerConnected {
		t.Errorf("Status = %v, want ConsumerConnected", c.Status)
	}
}

func TestSetConnectedUpdatesLastSeen(t *testing.T) {
	c := NewConsumer(Metadata{})

	oldLastSeen := c.LastSeen

	time.Sleep(10 * time.Millisecond)
	c.SetConnected(true)

	if !c.LastSeen.After(oldLastSeen) {
		t.Error("SetConnected(true) did not update LastSeen")
	}
}

func TestUpdateLastSeen(t *testing.T) {
	c := NewConsumer(Metadata{})

	oldLastSeen := c.LastSeen

	time.Sleep(10 * time.Millisecond)
	c.UpdateLastSeen()

	if !c.LastSeen.After(oldLastSeen) {
		t.Error("UpdateLastSeen() did not update LastSeen")
	}
}

func TestSetDisconnectedDoesNotUpdateLastSeen(t *testing.T) {
	c := NewConsumer(Metadata{})

	oldLastSeen := c.LastSeen

	time.Sleep(10 * time.Millisecond)
	c.SetConnected(false)

	if !c.LastSeen.Equal(oldLastSeen) {
		t.Error("SetConnected(false) unexpectedly updated LastSeen")
	}
}
