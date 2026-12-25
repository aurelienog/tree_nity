package consumer

import (
	"reflect"
	"testing"
)

func TestConsumerPackageIntegration(t *testing.T) {
	consumerManager := NewConsumerManager()
	prefixManager := NewPrefixManager()

	// Create consumers.
	consumers := []*Consumer{
		NewConsumer(Metadata{
			ClientID: "client_01",
			Topic:    "users",
			Prefix:   "user",
		}),
		NewConsumer(Metadata{
			ClientID: "client_02",
			Topic:    "users",
			Prefix:   "user.login",
		}),
		NewConsumer(Metadata{
			ClientID: "client_03",
			Topic:    "users",
			Prefix:   "",
		}),
		NewConsumer(Metadata{
			ClientID: "client_04",
			Topic:    "users",
			Prefix:   "payment",
		}),
	}

	// Verify that all consumers start disconnected.
	for _, c := range consumers {
		if c.IsConnected() {
			t.Errorf("Consumer %q should start disconnected",
				c.GetClientID())
		}
	}

	// Register consumers in ConsumerManager.
	for _, c := range consumers {
		if err := consumerManager.Register(c); err != nil {
			t.Fatalf("Register consumer %q: %v",
				c.GetClientID(), err)
		}
	}

	if got := consumerManager.Count(); got != 4 {
		t.Fatalf("ConsumerManager.Count() = %d, want 4", got)
	}

	allConsumers := consumerManager.All()

	if len(allConsumers) != 4 {
		t.Fatalf("ConsumerManager.All() returned %d consumers, want 4",
			len(allConsumers))
	}

	// Simulate successful IPC connections.
	for _, c := range consumers {
		c.SetConnected(true)

		if !c.IsConnected() {
			t.Fatalf("Consumer %q should be connected",
				c.GetClientID())
		}

		// Register prefix only after successful connection.
		if err := prefixManager.Register(
			c.GetPrefix(),
			c.GetClientID(),
		); err != nil {
			t.Fatalf("Register prefix for %q: %v",
				c.GetClientID(), err)
		}
	}

	// Simulate incoming messages.
	tests := []struct {
		name string
		key  []byte
		want []string
	}{
		{
			name: "user login message",
			key:  []byte("user.login.success"),
			want: []string{
				"client_03",
				"client_01",
				"client_02",
			},
		},
		{
			name: "user profile message",
			key:  []byte("user.profile"),
			want: []string{
				"client_03",
				"client_01",
			},
		},
		{
			name: "payment message",
			key:  []byte("payment.completed"),
			want: []string{
				"client_03",
				"client_04",
			},
		},
		{
			name: "unmatched message",
			key:  []byte("order.created"),
			want: []string{
				"client_03",
			},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			got := prefixManager.Match(test.key)

			if !reflect.DeepEqual(got, test.want) {
				t.Errorf("Match(%q) = %v, want %v",
					test.key, got, test.want)
			}

			// Verify that every matched consumer exists and is connected.
			for _, clientID := range got {
				c, err := consumerManager.Get(clientID)
				if err != nil {
					t.Errorf("Consumer %q not found: %v",
						clientID, err)
					continue
				}

				if !c.IsConnected() {
					t.Errorf("Consumer %q is disconnected",
						clientID)
				}
			}
		})
	}

	// Simulate client_01 disconnecting.
	disconnectedConsumer, err := consumerManager.Get("client_01")
	if err != nil {
		t.Fatalf("Get consumer: %v", err)
	}

	disconnectedConsumer.SetConnected(false)

	if disconnectedConsumer.IsConnected() {
		t.Error("Consumer client_01 should be disconnected")
	}

	// Remove its prefix from the routing index.
	if err := prefixManager.Unregister(
		disconnectedConsumer.GetPrefix(),
		disconnectedConsumer.GetClientID(),
	); err != nil {
		t.Fatalf("Unregister prefix: %v", err)
	}

	// Verify that the disconnected consumer no longer receives messages.
	got := prefixManager.Match([]byte("user.login.success"))

	want := []string{
		"client_03",
		"client_02",
	}

	if !reflect.DeepEqual(got, want) {
		t.Errorf("Match() after disconnect = %v, want %v",
			got, want)
	}

	// The disconnected consumer still exists in ConsumerManager.
	if _, err := consumerManager.Get("client_01"); err != nil {
		t.Errorf("Disconnected consumer should still exist: %v", err)
	}

	// Simulate complete consumer removal.
	if err := consumerManager.Unregister("client_01"); err != nil {
		t.Fatalf("Unregister consumer: %v", err)
	}

	allConsumers = consumerManager.All()

	if len(allConsumers) != 3 {
		t.Errorf("ConsumerManager.All() returned %d consumers, want 3",
			len(allConsumers))
	}

	if _, err := consumerManager.Get("client_01"); err != ErrConsumerNotFound {
		t.Errorf("Get() error = %v, want %v",
			err, ErrConsumerNotFound)
	}

	if got := consumerManager.Count(); got != 3 {
		t.Errorf("ConsumerManager.Count() = %d, want 3", got)
	}

	// Simulate updating client_02 subscription.
	updatedConsumer, err := consumerManager.Get("client_02")
	if err != nil {
		t.Fatalf("Get consumer: %v", err)
	}

	updatedConsumer.UpdateSubscription(
		"payments",
		"payment",
		"/tmp/client_02_updated",
	)

	if updatedConsumer.GetTopic() != "payments" {
		t.Errorf("GetTopic() = %q, want payments",
			updatedConsumer.GetTopic())
	}

	if updatedConsumer.GetPrefix() != "payment" {
		t.Errorf("GetPrefix() = %q, want payment",
			updatedConsumer.GetPrefix())
	}

	if updatedConsumer.GetIPCPath() != "/tmp/client_02_updated" {
		t.Errorf("GetIPCPath() = %q, want /tmp/client_02_updated",
			updatedConsumer.GetIPCPath())
	}

}
