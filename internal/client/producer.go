package client

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"strings"

	"tree_nity/internal/config"
	"tree_nity/internal/ipc"
)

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

// func (c *Client) produce(topic string, raw bool) error

// func (c *Client) produceRaw(topic string, input io.Reader) error

// func parseTextMessage(line string) ([]byte, []byte, error)

// func readRawMessage(input io.Reader) ([]byte, []byte, error)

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
		return err
	}

	return checkResponse(response)
}
