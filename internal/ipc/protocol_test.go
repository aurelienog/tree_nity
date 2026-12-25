package ipc

import (
	"bytes"
	"errors"
	"testing"

	"tree_nity/internal/config"
)

func TestRequestRoundTrip(t *testing.T) {
	cases := []struct {
		name string
		req  Request
	}{
		{
			name: "create topic",
			req: Request{
				Op:        OpCreate,
				ReplyPath: "/tmp/treenity.reply.1234.1",
				Topic:     "user_events",
			},
		},
		{
			name: "produce binary message",
			req: Request{
				Op:        OpProduce,
				ReplyPath: "/tmp/treenity.reply.1234.2",
				Topic:     "user_events",
				Key:       []byte{0x00, 0x01, 0xff},
				Value:     []byte{0xde, 0xad, 0x00, 0xbe, 0xef},
			},
		},
		{
			name: "subscribe with explicit offset 0",
			req: Request{
				Op:        OpSubscribe,
				ReplyPath: "/tmp/treenity.reply.1234.3",
				Topic:     "orders",
				ClientID:  "client0",
				Prefix:    "user.create",
				HasOffset: true,
				Offset:    0,
			},
		},
		{
			name: "one-way ACK without reply path",
			req: Request{
				Op:       OpAck,
				Topic:    "orders",
				ClientID: "client0",
				Offset:   42,
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			raw, err := EncodeRequest(tc.req)
			if err != nil {
				t.Fatalf("EncodeRequest() err = %v", err)
			}
			if len(raw) > config.MaxPacketSize {
				t.Fatalf("encoded size %d > PIPE_BUF %d", len(raw), config.MaxPacketSize)
			}

			got, err := ReadRequest(bytes.NewReader(raw))
			if err != nil {
				t.Fatalf("ReadRequest() err = %v", err)
			}
			if got.Op != tc.req.Op ||
				got.ReplyPath != tc.req.ReplyPath ||
				got.Topic != tc.req.Topic ||
				got.ClientID != tc.req.ClientID ||
				got.Prefix != tc.req.Prefix ||
				got.HasOffset != tc.req.HasOffset ||
				got.Offset != tc.req.Offset ||
				!bytes.Equal(got.Key, tc.req.Key) ||
				!bytes.Equal(got.Value, tc.req.Value) {
				t.Errorf("round-trip mismatch:\ngot:  %+v\nwant: %+v", got, tc.req)
			}
		})
	}
}

func TestEncodeRequestExceedsPipeBuf(t *testing.T) {
	huge := Request{
		Op:    OpProduce,
		Value: bytes.Repeat([]byte("x"), config.MaxPacketSize),
	}
	if _, err := EncodeRequest(huge); !errors.Is(err, ErrPacketTooLarge) {
		t.Fatalf("EncodeRequest() err = %v, want %v", err, ErrPacketTooLarge)
	}
}

func TestResponseRoundTrip(t *testing.T) {
	want := Response{
		ExitCode:    config.ExitSuccess,
		Offset:      7,
		ConsumerIPC: "/tmp/treenity.server.1337.client0",
		ErrMsg:      "",
		Payload:     []byte(`{"client":"client0","offset":7}`),
	}

	raw, err := EncodeResponse(want)
	if err != nil {
		t.Fatalf("EncodeResponse() err = %v", err)
	}
	got, err := ReadResponse(bytes.NewReader(raw))
	if err != nil {
		t.Fatalf("ReadResponse() err = %v", err)
	}
	if got.ExitCode != want.ExitCode ||
		got.Offset != want.Offset ||
		got.ConsumerIPC != want.ConsumerIPC ||
		got.ErrMsg != want.ErrMsg ||
		!bytes.Equal(got.Payload, want.Payload) {
		t.Errorf("got %+v, want %+v", got, want)
	}
}

func TestConsumerPacketRoundTrip(t *testing.T) {
	deliver := ConsumerPacket{
		Op:     OpDeliver,
		Offset: 15,
		Key:    []byte("user.login"),
		Value:  []byte{0x01, 0x00, 0x02},
	}
	shutdown := ConsumerPacket{Op: OpShutdown}

	var stream bytes.Buffer
	for _, pkt := range []ConsumerPacket{deliver, shutdown} {
		raw, err := EncodeConsumerPacket(pkt)
		if err != nil {
			t.Fatalf("EncodeConsumerPacket() err = %v", err)
		}
		stream.Write(raw)
	}

	got1, err := ReadConsumerPacket(&stream)
	if err != nil {
		t.Fatalf("ReadConsumerPacket(1) err = %v", err)
	}
	if got1.Op != OpDeliver || got1.Offset != 15 || !bytes.Equal(got1.Key, deliver.Key) || !bytes.Equal(got1.Value, deliver.Value) {
		t.Errorf("got1 = %+v, want %+v", got1, deliver)
	}

	got2, err := ReadConsumerPacket(&stream)
	if err != nil {
		t.Fatalf("ReadConsumerPacket(2) err = %v", err)
	}
	if got2.Op != OpShutdown {
		t.Errorf("got2.Op = %d, want OpShutdown (%d)", got2.Op, OpShutdown)
	}
}
