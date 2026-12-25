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
		{
			Metadata: Metadata{
				ClientID: "client_04",
				Topic:    "users",
				Prefix:   "payment",
			},
		},
	}

	// Register consumers and their prefixes.
	for _, c := range consumers {
		if err := consumerManager.Register(c); err != nil {
			t.Fatalf("Register consumer %q: %v",
				c.Metadata.ClientID, err)
		}

		if err := prefixManager.Register(
			c.Metadata.Prefix,
			c.Metadata.ClientID,
		); err != nil {
			t.Fatalf("Register prefix for %q: %v",
				c.Metadata.ClientID, err)
		}
	}

	// Verify registered consumers.
	if got := consumerManager.Count(); got != 4 {
		t.Fatalf("ConsumerManager.Count() = %d, want 4", got)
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

			// Verify that every matched ID exists in ConsumerManager.
			for _, clientID := range got {
				c, err := consumerManager.Get(clientID)
				if err != nil {
					t.Errorf("Consumer %q not found: %v",
						clientID, err)
					continue
				}

				if c.Metadata.ClientID != clientID {
					t.Errorf("Consumer ID = %q, want %q",
						c.Metadata.ClientID, clientID)
				}
			}
		})
	}

	// Remove one consumer from both managers.
	if err := consumerManager.Unregister("client_01"); err != nil {
		t.Fatalf("Unregister consumer: %v", err)
	}

	if err := prefixManager.Unregister("user", "client_01"); err != nil {
		t.Fatalf("Unregister prefix: %v", err)
	}

	// Verify that the removed consumer no longer receives messages.
	got := prefixManager.Match([]byte("user.login.success"))

	want := []string{
		"client_03",
		"client_02",
	}

	if !reflect.DeepEqual(got, want) {
		t.Errorf("Match() after unregister = %v, want %v",
			got, want)
	}

	// Verify that the consumer no longer exists.
	if _, err := consumerManager.Get("client_01"); err != ErrConsumerNotFound {
		t.Errorf("Get() error = %v, want %v",
			err, ErrConsumerNotFound)
	}
}
