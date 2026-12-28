package client

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"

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

	return readErr
}

func (c *Client) readMessages(
	fifo *os.File,
	command *Command,
) error {
	for {
		packet, err := ipc.ReadConsumerPacket(fifo)
		if err != nil {
			if errors.Is(err, io.EOF) {
				return ErrServerDisconnected
			}
			return ErrServerDisconnected
		}

		switch packet.Op {
		case ipc.OpDeliver:
			if err := c.printMessage(packet, command.Raw); err != nil {
				return err
			}

			if err := c.acknowledge(command, packet.Offset); err != nil {
				return err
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
	if !raw {
		_, err := fmt.Fprintf(
			os.Stdout,
			"%s:%s\n",
			packet.Key,
			packet.Value,
		)
		return err
	}

	// RAW: [key size][key][value size][value]
	if err := binary.Write(os.Stdout, binary.LittleEndian, uint32(len(packet.Key))); err != nil {
		return err
	}

	if _, err := os.Stdout.Write(packet.Key); err != nil {
		return err
	}

	if err := binary.Write(os.Stdout, binary.LittleEndian, uint32(len(packet.Value))); err != nil {
		return err
	}

	_, err := os.Stdout.Write(packet.Value)
	return err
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
