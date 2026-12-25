package topic

import (
	"context"
	"errors"
	"regexp"
	"sync"

	"tree_nity/internal/message"
)

var (
	// ErrInvalidTopicName is returned when a topic name does not match ^[a-zA-Z0-9_.-]{1,32}$ (Exit Code 1).
	ErrInvalidTopicName = errors.New("invalid topic name")

	// ErrTopicExists is returned when creating a topic that already exists (Exit Code 2).
	ErrTopicExists = errors.New("topic already exists")

	// ErrTopicNotFound is returned when accessing a topic that does not exist (Exit Code 2).
	ErrTopicNotFound = errors.New("topic not found")

	// ErrTopicClosed is returned when publishing to a topic whose worker has stopped.
	ErrTopicClosed = errors.New("topic is closed")
)

var validNameRe = regexp.MustCompile(`^[a-zA-Z0-9_.-]{1,32}$`)

// MessageHandler is invoked by a topic's dedicated worker goroutine right after a message is stored.
// Using a callback keeps internal/topic completely decoupled from internal/consumer.
type MessageHandler func(topicName string, msg message.Message)

// ValidateName checks that a topic name matches ^[a-zA-Z0-9_.-]{1,32}$.
func ValidateName(name string) error {
	if !validNameRe.MatchString(name) {
		return ErrInvalidTopicName
	}
	return nil
}

// Topic stores messages in memory and owns a dedicated worker goroutine for sequential processing.
type Topic struct {
	name      string
	onMessage MessageHandler

	mu         sync.RWMutex
	messages   []message.Message
	nextOffset uint32

	inbox     chan publishRequest
	ctx       context.Context
	cancel    context.CancelFunc
	wg        sync.WaitGroup
	closeOnce sync.Once
}

// NewTopic creates a topic and starts its dedicated worker goroutine.
func NewTopic(name string, onMessage MessageHandler) (*Topic, error) {
	if err := ValidateName(name); err != nil {
		return nil, err
	}

	ctx, cancel := context.WithCancel(context.Background())
	t := &Topic{
		name:      name,
		onMessage: onMessage,
		messages:  make([]message.Message, 0),
		inbox:     make(chan publishRequest, 64),
		ctx:       ctx,
		cancel:    cancel,
	}

	t.wg.Add(1)
	go t.runWorker()

	return t, nil
}

// Name returns the topic's name.
func (t *Topic) Name() string {
	return t.name
}

// Publish sends a message to the topic's dedicated worker goroutine and waits for its assigned offset.
func (t *Topic) Publish(ctx context.Context, msg message.Message) (uint32, error) {
	if err := msg.Validate(); err != nil {
		return 0, err
	}

	resCh := make(chan publishResult, 1)
	req := publishRequest{
		msg:   msg,
		resCh: resCh,
	}

	select {
	case <-t.ctx.Done():
		return 0, ErrTopicClosed
	case <-ctx.Done():
		return 0, ctx.Err()
	case t.inbox <- req:
	}

	select {
	case <-t.ctx.Done():
		return 0, ErrTopicClosed
	case <-ctx.Done():
		return 0, ctx.Err()
	case res := <-resCh:
		return res.offset, res.err
	}
}

// GetFromOffset returns a copy of all stored messages with Offset >= startOffset (for replay/catch-up).
func (t *Topic) GetFromOffset(startOffset uint32) []message.Message {
	t.mu.RLock()
	defer t.mu.RUnlock()

	if int(startOffset) >= len(t.messages) {
		return nil
	}

	slice := t.messages[startOffset:]
	out := make([]message.Message, len(slice))
	copy(out, slice)
	return out
}

// MessageCount returns the total number of messages stored in the topic (also the next offset).
func (t *Topic) MessageCount() uint32 {
	t.mu.RLock()
	defer t.mu.RUnlock()
	return t.nextOffset
}

// Close stops the topic's dedicated worker goroutine and waits until it exits.
func (t *Topic) Close() {
	t.closeOnce.Do(func() {
		t.cancel()
		t.wg.Wait()
	})
}
