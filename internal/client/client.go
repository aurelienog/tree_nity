package client

import (
	"context"
	"errors"
	"os"

	"tree_nity/internal/ipc"
)

// Client represents the message queue client.
type Client struct {
	ipcIdentifier string
}

// NewClient creates a new client.
func NewClient(ipcIdentifier string) *Client {
	return &Client{
		ipcIdentifier: ipcIdentifier,
	}
}

// Execute runs the requested command.
func (c *Client) Execute(ctx context.Context, command *Command) (string, error) {
	if command == nil {
		return "", ErrInvalidCommand
	}

	switch command.Name {
	case "create":
		return c.createTopic(command.Topic)

	case "list":
		return c.listTopics()

	case "info":
		return c.getConsumerInfo(command.ClientID)

	case "produce":
		return "", c.produce(ctx, command.Topic, command.Raw, os.Stdin)

	case "subscribe":
		return "", c.subscribe(ctx, command)

	default:
		return "", ErrUnsupportedCommand
	}
}

func (c *Client) createTopic(topic string) (string, error) {
	req := ipc.Request{
		Op:    ipc.OpCreate,
		Topic: topic,
	}

	response, err := c.sendRequest(req)
	if err != nil {
		return "", err
	}

	if err := checkResponse(response); err != nil {
		return "", err
	}

	return "topic created", nil
}

func (c *Client) listTopics() (string, error) {
	req := ipc.Request{
		Op: ipc.OpList,
	}

	response, err := c.sendRequest(req)
	if err != nil {
		return "", err
	}

	if err := checkResponse(response); err != nil {
		return "", err
	}

	return string(response.Payload), nil
}

func (c *Client) getConsumerInfo(clientID string) (string, error) {
	req := ipc.Request{
		Op:       ipc.OpInfo,
		ClientID: clientID,
	}

	response, err := c.sendRequest(req)
	if err != nil {
		return "", err
	}

	if err := checkResponse(response); err != nil {
		return "", err
	}

	return string(response.Payload), nil
}

func (c *Client) sendRequest(req ipc.Request) (ipc.Response, error) {
	replyChannel, err := ipc.NewReplyChannel()
	if err != nil {
		return ipc.Response{}, ErrClientIPC
	}
	defer replyChannel.Close()

	response, err := replyChannel.Call(c.ipcIdentifier, req, 0)
	if err != nil {
		if errors.Is(err, ipc.ErrInvalidIPC) {
			return ipc.Response{}, ErrInvalidIPC
		}

		return ipc.Response{}, ErrServerDisconnected
	}

	return response, nil
}

func checkResponse(response ipc.Response) error {
	if response.ExitCode != 0 {
		return &ServerError{
			ExitCode: response.ExitCode,
			Message:  response.ErrMsg,
		}
	}

	return nil
}

func (c *Client) sendOneWayRequest(req ipc.Request) error {
	err := ipc.SendRequest(c.ipcIdentifier, req)
	if err != nil {
		if errors.Is(err, ipc.ErrInvalidIPC) {
			return ErrInvalidIPC
		}
		return ErrServerDisconnected
	}

	return nil
}
