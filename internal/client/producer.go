package client

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"strings"

	"tree_nity/internal/config"
	"tree_nity/internal/ipc"
	"tree_nity/internal/message"
)

type producerItem struct {
	key   []byte
	value []byte
	err   error
}

func (c *Client) produce(
	ctx context.Context,
	topic string,
	raw bool,
	input io.Reader,
) error {
	rc, err := ipc.NewReplyChannel()
	if err != nil {
		return ErrClientIPC
	}
	defer rc.Close()

	if err := c.checkTopicExistsWithChannel(rc, topic); err != nil {
		return err
	}

	ch := make(chan producerItem, 1)

	go func() {
		defer close(ch)

		if raw {
			c.readRawInput(input, ch)
			return
		}

		c.readTextInput(input, ch)
	}()

	for {
		select {
		case <-ctx.Done():
			return nil

		case item, ok := <-ch:
			if !ok {
				return nil
			}

			if item.err != nil {
				return item.err
			}

			if err := c.sendMessageWithChannel(rc, topic, item.key, item.value); err != nil {
				return err
			}
		}
	}
}

func readRawMessage(input io.Reader) ([]byte, []byte, error) {
	msg, err := message.ReadRawProducerRecord(input)
	if err != nil {
		if errors.Is(err, message.ErrIncompleteRecord) {
			return nil, nil, ErrIncompleteRawMessage
		}
		return nil, nil, err
	}

	return msg.Key, msg.Value, nil
}

func parseTextMessage(line string) ([]byte, []byte, error) {
	key, value, found := strings.Cut(line, ":")
	if !found {
		return nil, nil, errors.New("invalid message format: expected key:body")
	}

	return []byte(key), []byte(value), nil
}

func (c *Client) checkTopicExists(topic string) error {
	resp, err := c.sendRequest(ipc.Request{
		Op:    ipc.OpTopicExists,
		Topic: topic,
	})
	if err != nil {
		return err
	}

	return checkResponse(resp)
}

func (c *Client) readTextInput(input io.Reader, ch chan<- producerItem) {
	scanner := bufio.NewScanner(input)

	for scanner.Scan() {
		line := strings.TrimSuffix(scanner.Text(), "\r")

		if line == "" {
			continue
		}

		key, value, err := parseTextMessage(line)
		if err != nil {
			ch <- producerItem{err: err}
			return
		}

		if len(key)+len(value) > config.MaxPayloadSize {
			ch <- producerItem{
				err: fmt.Errorf(
					"message exceeds maximum payload size of %d bytes",
					config.MaxPayloadSize,
				),
			}
			return
		}

		ch <- producerItem{
			key:   key,
			value: value,
		}
	}

	if err := scanner.Err(); err != nil {
		ch <- producerItem{err: err}
	}
}

func (c *Client) readRawInput(input io.Reader, ch chan<- producerItem) {
	for {
		key, value, err := readRawMessage(input)

		if errors.Is(err, io.EOF) {
			return
		}

		if err != nil {
			ch <- producerItem{err: err}
			return
		}

		ch <- producerItem{
			key:   key,
			value: value,
		}
	}
}

func (c *Client) checkTopicExistsWithChannel(
	rc *ipc.ReplyChannel,
	topic string,
) error {
	response, err := rc.Call(c.ipcIdentifier, ipc.Request{
		Op:    ipc.OpTopicExists,
		Topic: topic,
	}, 0)
	if err != nil {
		if errors.Is(err, ipc.ErrInvalidIPC) {
			return ErrServerDisconnected
		}
		return ErrServerDisconnected
	}

	return checkResponse(response)
}

func (c *Client) sendMessageWithChannel(
	rc *ipc.ReplyChannel,
	topic string,
	key, value []byte,
) error {
	response, err := rc.Call(c.ipcIdentifier, ipc.Request{
		Op:    ipc.OpProduce,
		Topic: topic,
		Key:   key,
		Value: value,
	}, 0)
	if err != nil {
		if errors.Is(err, ipc.ErrInvalidIPC) {
			return ErrServerDisconnected
		}
		return ErrServerDisconnected
	}

	return checkResponse(response)
}
