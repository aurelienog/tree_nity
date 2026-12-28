package client

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"strings"

	"tree_nity/internal/config"
	"tree_nity/internal/ipc"
	"tree_nity/internal/message"
)

func (c *Client) produce(topic string, raw bool, input io.Reader) error {
	if err := c.checkTopicExists(topic); err != nil {
		return err
	}

	if raw {
		return c.produceRaw(topic, input)
	}

	return c.produceText(topic, input)
}

func (c *Client) produceText(topic string, input io.Reader) error {
	scanner := bufio.NewScanner(input)

	for scanner.Scan() {
		line := strings.TrimSuffix(scanner.Text(), "\r")

		key, value, err := parseTextMessage(line)
		if err != nil {
			return err
		}

		if len(key)+len(value) > config.MaxPayloadSize {
			return fmt.Errorf(
				"message exceeds maximum payload size of %d bytes",
				config.MaxPayloadSize,
			)
		}

		if err := c.sendMessage(topic, key, value); err != nil {
			return err
		}
	}

	if err := scanner.Err(); err != nil {
		return err
	}

	return nil
}

func (c *Client) produceRaw(topic string, input io.Reader) error {
	for {
		key, value, err := readRawMessage(input)

		if errors.Is(err, io.EOF) {
			return nil
		}

		if err != nil {
			return err
		}

		if err := c.sendMessage(topic, key, value); err != nil {
			return err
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

func (c *Client) sendMessage(topic string, key, value []byte) error {
	response, err := c.sendRequest(ipc.Request{
		Op:    ipc.OpProduce,
		Topic: topic,
		Key:   key,
		Value: value,
	})
	if err != nil {
		if errors.Is(err, ErrInvalidIPC) {
			return ErrServerDisconnected
		}
		return err
	}

	return checkResponse(response)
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
