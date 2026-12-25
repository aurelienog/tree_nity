package consumer

import (
	"fmt"
	"reflect"
	"sync"
	"testing"
)

func TestNewPrefixManager(t *testing.T) {
	manager := NewPrefixManager()

	if manager == nil {
		t.Fatal("NewPrefixManager() returned nil")
	}

	if manager.trie == nil {
		t.Fatal("PrefixManager trie should not be nil")
	}

	if got := manager.Match([]byte("anything")); len(got) != 0 {
		t.Errorf("Match() = %v, want empty result", got)
	}
}

func TestRegisterAndMatch(t *testing.T) {
	manager := NewPrefixManager()

	if err := manager.Register("user", "client_01"); err != nil {
		t.Fatalf("Register() error = %v", err)
	}

	got := manager.Match([]byte("user.login"))

	want := []string{"client_01"}

	if !reflect.DeepEqual(got, want) {
		t.Errorf("Match() = %v, want %v", got, want)
	}
}

func TestRegisterMultipleClientsSamePrefix(t *testing.T) {
	manager := NewPrefixManager()

	clients := []string{"client_01", "client_02", "client_03"}

	for _, clientID := range clients {
		if err := manager.Register("user", clientID); err != nil {
			t.Fatalf("Register() error = %v", err)
		}
	}

	got := manager.Match([]byte("user.login"))

	if !reflect.DeepEqual(got, clients) {
		t.Errorf("Match() = %v, want %v", got, clients)
	}
}

func TestRegisterMultiplePrefixes(t *testing.T) {
	manager := NewPrefixManager()

	subscriptions := []struct {
		prefix   string
		clientID string
	}{
		{"u", "client_01"},
		{"user", "client_02"},
		{"user.login", "client_03"},
	}

	for _, sub := range subscriptions {
		if err := manager.Register(sub.prefix, sub.clientID); err != nil {
			t.Fatalf("Register(%q, %q) error = %v",
				sub.prefix, sub.clientID, err)
		}
	}

	got := manager.Match([]byte("user.login.success"))

	want := []string{"client_01", "client_02", "client_03"}

	if !reflect.DeepEqual(got, want) {
		t.Errorf("Match() = %v, want %v", got, want)
	}
}

func TestRegisterDuplicateClient(t *testing.T) {
	manager := NewPrefixManager()

	if err := manager.Register("user", "client_01"); err != nil {
		t.Fatalf("Register() error = %v", err)
	}

	if err := manager.Register("user", "client_01"); err != nil {
		t.Fatalf("Register() duplicate error = %v", err)
	}

	got := manager.Match([]byte("user.login"))

	want := []string{"client_01"}

	if !reflect.DeepEqual(got, want) {
		t.Errorf("Match() = %v, want %v", got, want)
	}
}

func TestRegisterEmptyClientID(t *testing.T) {
	manager := NewPrefixManager()

	err := manager.Register("user", "")

	if err != ErrInvalidPrefixClientID {
		t.Errorf("Register() error = %v, want %v",
			err, ErrInvalidPrefixClientID)
	}
}

func TestUnregister(t *testing.T) {
	manager := NewPrefixManager()

	if err := manager.Register("user", "client_01"); err != nil {
		t.Fatalf("Register() error = %v", err)
	}

	if err := manager.Unregister("user", "client_01"); err != nil {
		t.Fatalf("Unregister() error = %v", err)
	}

	got := manager.Match([]byte("user.login"))

	if len(got) != 0 {
		t.Errorf("Match() = %v, want empty result", got)
	}
}

func TestUnregisterOneOfMultipleClients(t *testing.T) {
	manager := NewPrefixManager()

	manager.Register("user", "client_01")
	manager.Register("user", "client_02")

	if err := manager.Unregister("user", "client_01"); err != nil {
		t.Fatalf("Unregister() error = %v", err)
	}

	got := manager.Match([]byte("user.login"))

	want := []string{"client_02"}

	if !reflect.DeepEqual(got, want) {
		t.Errorf("Match() = %v, want %v", got, want)
	}
}

func TestUnregisterEmptyClientID(t *testing.T) {
	manager := NewPrefixManager()

	err := manager.Unregister("user", "")

	if err != ErrInvalidPrefixClientID {
		t.Errorf("Unregister() error = %v, want %v",
			err, ErrInvalidPrefixClientID)
	}
}

func TestUnregisterNonExistentClient(t *testing.T) {
	manager := NewPrefixManager()

	manager.Register("user", "client_01")

	if err := manager.Unregister("user", "client_02"); err != nil {
		t.Fatalf("Unregister() error = %v", err)
	}

	got := manager.Match([]byte("user.login"))

	want := []string{"client_01"}

	if !reflect.DeepEqual(got, want) {
		t.Errorf("Match() = %v, want %v", got, want)
	}
}

func TestMatchNonMatchingPrefix(t *testing.T) {
	manager := NewPrefixManager()

	manager.Register("user", "client_01")

	got := manager.Match([]byte("payment"))

	if len(got) != 0 {
		t.Errorf("Match() = %v, want empty result", got)
	}
}

func TestEmptyPrefixWildcard(t *testing.T) {
	manager := NewPrefixManager()

	manager.Register("", "client_01")
	manager.Register("user", "client_02")

	tests := []struct {
		name string
		key  []byte
		want []string
	}{
		{
			name: "matching key",
			key:  []byte("user.login"),
			want: []string{"client_01", "client_02"},
		},
		{
			name: "non matching key",
			key:  []byte("payment"),
			want: []string{"client_01"},
		},
		{
			name: "empty key",
			key:  []byte{},
			want: []string{"client_01"},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			got := manager.Match(test.key)

			if !reflect.DeepEqual(got, test.want) {
				t.Errorf("Match() = %v, want %v", got, test.want)
			}
		})
	}
}

func TestEmptyPrefixDuplicateRegistration(t *testing.T) {
	manager := NewPrefixManager()

	manager.Register("", "client_01")
	manager.Register("", "client_01")

	got := manager.Match([]byte("anything"))

	want := []string{"client_01"}

	if !reflect.DeepEqual(got, want) {
		t.Errorf("Match() = %v, want %v", got, want)
	}
}

func TestBinaryPrefix(t *testing.T) {
	manager := NewPrefixManager()

	prefix := string([]byte{0xFF, 0x00, 0xFE})
	key := []byte{0xFF, 0x00, 0xFE, 0x01, 0x02}

	if err := manager.Register(prefix, "client_01"); err != nil {
		t.Fatalf("Register() error = %v", err)
	}

	got := manager.Match(key)

	want := []string{"client_01"}

	if !reflect.DeepEqual(got, want) {
		t.Errorf("Match() = %v, want %v", got, want)
	}
}

func TestBinaryPrefixMismatch(t *testing.T) {
	manager := NewPrefixManager()

	prefix := string([]byte{0xFF, 0x00})
	key := []byte{0xFF, 0x01}

	manager.Register(prefix, "client_01")

	got := manager.Match(key)

	if len(got) != 0 {
		t.Errorf("Match() = %v, want empty result", got)
	}
}

func TestConcurrentRegisterAndMatch(t *testing.T) {
	manager := NewPrefixManager()

	var wg sync.WaitGroup

	for i := 0; i < 100; i++ {
		wg.Add(1)

		go func(i int) {
			defer wg.Done()

			clientID := fmt.Sprintf("client_%03d", i)

			if err := manager.Register("user", clientID); err != nil {
				t.Errorf("Register() error = %v", err)
			}

			manager.Match([]byte("user.login"))
		}(i)
	}

	wg.Wait()

	got := manager.Match([]byte("user.login"))

	if len(got) != 100 {
		t.Errorf("Match() returned %d clients, want 100", len(got))
	}
}

func TestConcurrentRegisterUnregisterAndMatch(t *testing.T) {
	manager := NewPrefixManager()

	var wg sync.WaitGroup

	for i := 0; i < 100; i++ {
		wg.Add(1)

		go func(i int) {
			defer wg.Done()

			clientID := fmt.Sprintf("client_%03d", i)

			if err := manager.Register("user", clientID); err != nil {
				t.Errorf("Register() error = %v", err)
				return
			}

			manager.Match([]byte("user.login"))

			if err := manager.Unregister("user", clientID); err != nil {
				t.Errorf("Unregister() error = %v", err)
			}
		}(i)
	}

	wg.Wait()

	got := manager.Match([]byte("user.login"))

	if len(got) != 0 {
		t.Errorf("Match() = %v, want empty result", got)
	}
}
