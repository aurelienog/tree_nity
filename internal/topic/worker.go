package topic

import "tree_nity/internal/message"

type publishRequest struct {
	msg   message.Message
	resCh chan publishResult
}

type publishResult struct {
	offset uint32
	err    error
}

// runWorker is the dedicated goroutine per topic required by the subject.
// It serializes offset assignment, stores messages in memory, and triggers delivery.
func (t *Topic) runWorker() {
	defer t.wg.Done()

	for {
		select {
		case <-t.ctx.Done():
			return
		case req := <-t.inbox:
			stored, err := t.appendMessage(req.msg)
			if err == nil && t.onMessage != nil {
				t.onMessage(t.name, stored)
			}
			req.resCh <- publishResult{
				offset: stored.Offset,
				err:    err,
			}
		}
	}
}

func (t *Topic) appendMessage(raw message.Message) (message.Message, error) {
	msg, err := message.New(raw.Key, raw.Value)
	if err != nil {
		return message.Message{}, err
	}

	t.mu.Lock()
	msg.Offset = t.nextOffset
	t.messages = append(t.messages, msg)
	t.nextOffset++
	t.mu.Unlock()

	return msg, nil
}
