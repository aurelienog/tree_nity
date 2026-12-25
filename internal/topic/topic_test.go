package topic

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"

	"tree_nity/internal/message"
)

func TestValidateTopicName(t *testing.T) {
	valid := []string{"a", "user_events", "orders-1.v2", "12345678901234567890123456789012"}
	for _, name := range valid {
		if err := ValidateName(name); err != nil {
			t.Errorf("ValidateName(%q) unexpected error: %v", name, err)
		}
	}

	invalid := []string{"", "bad space", "bad/slash", "bad:colon", "123456789012345678901234567890123"}
	for _, name := range invalid {
		if err := ValidateName(name); !errors.Is(err, ErrInvalidTopicName) {
			t.Errorf("ValidateName(%q) err = %v, want %v", name, err, ErrInvalidTopicName)
		}
	}
}

func TestManagerCreateGetList(t *testing.T) {
	mgr := NewManager(nil)
	defer mgr.Close()

	if _, err := mgr.Create("user_events"); err != nil {
		t.Fatalf("Create(user_events) err = %v", err)
	}
	if _, err := mgr.Create("orders"); err != nil {
		t.Fatalf("Create(orders) err = %v", err)
	}

	// Duplicate creation must fail with ErrTopicExists
	if _, err := mgr.Create("user_events"); !errors.Is(err, ErrTopicExists) {
		t.Errorf("duplicate Create err = %v, want %v", err, ErrTopicExists)
	}

	// Missing topic must fail with ErrTopicNotFound
	if _, err := mgr.Get("unknown"); !errors.Is(err, ErrTopicNotFound) {
		t.Errorf("Get(unknown) err = %v, want %v", err, ErrTopicNotFound)
	}

	// List must preserve deterministic creation order
	list := mgr.List()
	if len(list) != 2 || list[0] != "user_events" || list[1] != "orders" {
		t.Errorf("List() = %v, want [user_events orders]", list)
	}
}

func TestTopicPublishReplayAndCallback(t *testing.T) {
	var mu sync.Mutex
	var delivered []message.Message

	mgr := NewManager(func(topicName string, msg message.Message) {
		mu.Lock()
		defer mu.Unlock()
		delivered = append(delivered, msg)
	})
	defer mgr.Close()

	tp, err := mgr.Create("events")
	if err != nil {
		t.Fatalf("Create() err = %v", err)
	}

	ctx := context.Background()
	for i := 0; i < 4; i++ {
		msg := message.Message{
			Key:   []byte(fmt.Sprintf("k%d", i)),
			Value: []byte(fmt.Sprintf("v%d", i)),
		}
		off, err := tp.Publish(ctx, msg)
		if err != nil {
			t.Fatalf("Publish(%d) err = %v", i, err)
		}
		if off != uint32(i) {
			t.Fatalf("Publish(%d) offset = %d, want %d", i, off, i)
		}
	}

	// Callback must have received all 4 messages in offset order
	mu.Lock()
	if len(delivered) != 4 {
		t.Fatalf("delivered len = %d, want 4", len(delivered))
	}
	for i, m := range delivered {
		if m.Offset != uint32(i) {
			t.Errorf("delivered[%d].Offset = %d, want %d", i, m.Offset, i)
		}
	}
	mu.Unlock()

	// Replay from offset 2 -> must return offsets 2 and 3
	replayed := tp.GetFromOffset(2)
	if len(replayed) != 2 || replayed[0].Offset != 2 || replayed[1].Offset != 3 {
		t.Fatalf("GetFromOffset(2) = %+v", replayed)
	}
	if !bytes.Equal(replayed[0].Key, []byte("k2")) {
		t.Errorf("replayed[0].Key = %q, want k2", replayed[0].Key)
	}

	// Out-of-range offset returns nil without panicking
	if got := tp.GetFromOffset(99); got != nil {
		t.Errorf("GetFromOffset(99) = %v, want nil", got)
	}
}

func TestTopicConcurrentProducers(t *testing.T) {
	mgr := NewManager(nil)
	defer mgr.Close()

	tp, err := mgr.Create("stress")
	if err != nil {
		t.Fatalf("Create() err = %v", err)
	}

	const producers = 5
	const msgsPerProducer = 50
	total := producers * msgsPerProducer

	var wg sync.WaitGroup
	errCh := make(chan error, total)

	for p := 0; p < producers; p++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			ctx := context.Background()
			for i := 0; i < msgsPerProducer; i++ {
				msg := message.Message{
					Key:   []byte(fmt.Sprintf("p%d.%d", id, i)),
					Value: []byte("data"),
				}
				if _, err := tp.Publish(ctx, msg); err != nil {
					errCh <- err
					return
				}
			}
		}(p)
	}

	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatalf("concurrent Publish error: %v", err)
	}

	if tp.MessageCount() != uint32(total) {
		t.Fatalf("MessageCount() = %d, want %d", tp.MessageCount(), total)
	}

	all := tp.GetFromOffset(0)
	if len(all) != total {
		t.Fatalf("GetFromOffset(0) len = %d, want %d", len(all), total)
	}
	for i, m := range all {
		if m.Offset != uint32(i) {
			t.Fatalf("message %d has Offset %d, want %d", i, m.Offset, i)
		}
	}
}

func TestPublishAfterCloseReturnsError(t *testing.T) {
	mgr := NewManager(nil)
	tp, err := mgr.Create("closing")
	if err != nil {
		t.Fatalf("Create() err = %v", err)
	}

	mgr.Close()

	_, err = tp.Publish(context.Background(), message.Message{Key: []byte("k"), Value: []byte("v")})
	if !errors.Is(err, ErrTopicClosed) {
		t.Fatalf("Publish after Close err = %v, want %v", err, ErrTopicClosed)
	}
}
