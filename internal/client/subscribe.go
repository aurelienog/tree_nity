package client

import (
	"context"
	"errors"
	"fmt"
	"os"
	"tree_nity/internal/message"

	"tree_nity/internal/ipc"
)

func (c *Client) subscribe(ctx context.Context, command *Command) error {
	if ctx.Err() != nil {
		return nil
	}

	req := ipc.Request{
		Op:        ipc.OpSubscribe,
		Topic:     command.Topic,
		ClientID:  command.ClientID,
		Prefix:    command.Prefix,
		HasOffset: command.Offset != nil,
	}

	if command.Offset != nil {
		req.Offset = *command.Offset
	}

	response, err := c.sendRequest(req)
	if err != nil {
		return err
	}

	if err := checkResponse(response); err != nil {
		return err
	}

	fifo, err := ipc.OpenConsumerFIFORead(response.ConsumerIPC)
	if err != nil {
		if errors.Is(err, ipc.ErrInvalidIPC) {
			return ErrInvalidIPC
		}
		return ErrServerDisconnected
	}
	defer fifo.Close()

	if _, err := fmt.Fprintf(os.Stdout, "subscribed to %s\n", command.Topic); err != nil {
		_ = c.disconnect(command)
		return err
	}

	done := make(chan struct{})
	defer close(done)

	go func() {
		select {
		case <-ctx.Done():
			_ = fifo.Close()
		case <-done:
		}
	}()

	readErr := c.readMessages(fifo, command)

	if ctx.Err() != nil {
		if err := c.disconnect(command); err != nil {
			return err
		}
		return nil
	}

	if readErr != nil && !errors.Is(readErr, ErrServerDisconnected) {
		_ = c.disconnect(command)
	}

	return readErr
}

func (c *Client) readMessages(
	fifo *os.File,
	command *Command,
) error {
	for {
		packet, err := ipc.ReadConsumerPacket(fifo)
		if err != nil {
			return ErrServerDisconnected
		}

		switch packet.Op {
		case ipc.OpDeliver:
			if err := c.printMessage(packet, command.Raw); err != nil {
				return err
			}

			if err := c.acknowledge(command, packet.Offset); err != nil {
				fmt.Fprintf(os.Stderr, "client: ack failed for offset %d: %v\n", packet.Offset, err)
			}

		case ipc.OpShutdown:
			return nil

		default:
			return fmt.Errorf(
				"unexpected consumer packet operation: %d",
				packet.Op,
			)
		}
	}
}

func (c *Client) disconnect(command *Command) error {
	req := ipc.Request{
		Op:       ipc.OpDisconnect,
		Topic:    command.Topic,
		ClientID: command.ClientID,
	}

	response, err := c.sendRequest(req)
	if err != nil {
		return err
	}

	return checkResponse(response)
}

func (c *Client) printMessage(packet ipc.ConsumerPacket, raw bool) error {
	msg := message.Message{
		Offset: packet.Offset,
		Key:    packet.Key,
		Value:  packet.Value,
	}

	if !raw {
		return message.WriteTextRecord(os.Stdout, msg)
	}

	return message.WriteRawConsumerRecord(os.Stdout, msg)
}

func (c *Client) acknowledge(command *Command, messageOffset uint32) error {
	if messageOffset == ^uint32(0) {
		return fmt.Errorf("cannot acknowledge maximum offset")
	}

	req := ipc.Request{
		Op:       ipc.OpAck,
		Topic:    command.Topic,
		ClientID: command.ClientID,
		Offset:   messageOffset + 1,
	}

	return c.sendOneWayRequest(req)
}
