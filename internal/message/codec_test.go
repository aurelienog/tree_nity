package message

import (
	"bytes"
	"encoding/binary"
	"errors"
	"io"
	"testing"

	"tree_nity/internal/config"
)

func TestParseAndWriteTextLine(t *testing.T) {
	tests := []struct {
		name      string
		line      string
		wantKey   string
		wantValue string
		wantErr   error
	}{
		{
			name:      "JSON body with multiple colons",
			line:      `user.create:{"user":"reach","age":25}`,
			wantKey:   "user.create",
			wantValue: `{"user":"reach","age":25}`,
		},
		{
			name:      "empty key",
			line:      ":only-body",
			wantKey:   "",
			wantValue: "only-body",
		},
		{
			name:      "empty body",
			line:      "only-key:",
			wantKey:   "only-key",
			wantValue: "",
		},
		{
			name:    "missing colon fails",
			line:    "no-separator-here",
			wantErr: ErrInvalidTextFormat,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			msg, err := ParseTextLine([]byte(tc.line))
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("ParseTextLine() err = %v, want %v", err, tc.wantErr)
			}
			if tc.wantErr != nil {
				return
			}
			if string(msg.Key) != tc.wantKey || string(msg.Value) != tc.wantValue {
				t.Fatalf("got (%q, %q), want (%q, %q)", msg.Key, msg.Value, tc.wantKey, tc.wantValue)
			}

			var out bytes.Buffer
			if err := WriteTextRecord(&out, msg); err != nil {
				t.Fatalf("WriteTextRecord() err = %v", err)
			}
			wantOut := tc.line + "\n"
			if out.String() != wantOut {
				t.Errorf("WriteTextRecord() = %q, want %q", out.String(), wantOut)
			}
		})
	}
}

func TestRawProducerBackToBackRecords(t *testing.T) {
	input := []Message{
		{Key: []byte("user.create"), Value: []byte(`{"id":1}`)},
		{Key: []byte{0x00, 0xff, 0x10}, Value: []byte{0xde, 0xad, 0x00, 0xbe, 0xef}},
		{Key: []byte{}, Value: []byte{}},
		{Key: bytes.Repeat([]byte("a"), 512), Value: bytes.Repeat([]byte("b"), 512)},
	}

	var stream bytes.Buffer
	for _, m := range input {
		if err := WriteRawProducerRecord(&stream, m); err != nil {
			t.Fatalf("WriteRawProducerRecord() err = %v", err)
		}
	}

	var got []Message
	for {
		m, err := ReadRawProducerRecord(&stream)
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatalf("ReadRawProducerRecord() unexpected err = %v", err)
		}
		got = append(got, m)
	}

	if len(got) != len(input) {
		t.Fatalf("read %d records, want %d", len(got), len(input))
	}
	for i := range input {
		if !bytes.Equal(got[i].Key, input[i].Key) || !bytes.Equal(got[i].Value, input[i].Value) {
			t.Errorf("record %d mismatch: got (%x, %x), want (%x, %x)",
				i, got[i].Key, got[i].Value, input[i].Key, input[i].Value)
		}
	}
}

func TestRawProducerPartialAndInvalidRecords(t *testing.T) {
	// Build one valid record to test every possible truncation point.
	var valid bytes.Buffer
	if err := WriteRawProducerRecord(&valid, Message{
		Key:   []byte("abc"),
		Value: []byte("12345"),
	}); err != nil {
		t.Fatalf("setup failed: %v", err)
	}
	fullBytes := valid.Bytes()

	// Every prefix length from 1 to len-1 must fail with ErrIncompleteRecord.
	for cut := 1; cut < len(fullBytes); cut++ {
		_, err := ReadRawProducerRecord(bytes.NewReader(fullBytes[:cut]))
		if !errors.Is(err, ErrIncompleteRecord) {
			t.Errorf("truncation at %d/%d bytes: err = %v, want %v", cut, len(fullBytes), err, ErrIncompleteRecord)
		}
	}

	// Empty stream must return clean io.EOF.
	if _, err := ReadRawProducerRecord(bytes.NewReader(nil)); !errors.Is(err, io.EOF) {
		t.Errorf("empty stream: err = %v, want io.EOF", err)
	}

	// Negative keysize must fail with ErrInvalidRecord (no panic/OOM).
	var negBuf [4]byte
	neg := int32(-1)
	binary.LittleEndian.PutUint32(negBuf[:], uint32(neg))
	if _, err := ReadRawProducerRecord(bytes.NewReader(negBuf[:])); !errors.Is(err, ErrInvalidRecord) {
		t.Errorf("negative keysize: err = %v, want %v", err, ErrInvalidRecord)
	}

	// Huge keysize (> 1024) must fail with ErrMessageTooLarge BEFORE allocating.
	var hugeBuf [4]byte
	binary.LittleEndian.PutUint32(hugeBuf[:], uint32(config.MaxPayloadSize+1))
	if _, err := ReadRawProducerRecord(bytes.NewReader(hugeBuf[:])); !errors.Is(err, ErrMessageTooLarge) {
		t.Errorf("oversized keysize: err = %v, want %v", err, ErrMessageTooLarge)
	}
}

func TestRawConsumerRoundTripAndEndianness(t *testing.T) {
	want := Message{
		Offset: 0x01020304,
		Key:    []byte("k"),
		Value:  []byte("hi"),
	}

	var buf bytes.Buffer
	if err := WriteRawConsumerRecord(&buf, want); err != nil {
		t.Fatalf("WriteRawConsumerRecord() err = %v", err)
	}

	// Verify exact little-endian wire layout:
	// offset=0x01020304 -> [04 03 02 01]
	// keysize=1         -> [01 00 00 00]
	// key="k"           -> [6b]
	// valuesize=2       -> [02 00 00 00]
	// value="hi"        -> [68 69]
	expectedBytes := []byte{
		0x04, 0x03, 0x02, 0x01,
		0x01, 0x00, 0x00, 0x00,
		'k',
		0x02, 0x00, 0x00, 0x00,
		'h', 'i',
	}
	if !bytes.Equal(buf.Bytes(), expectedBytes) {
		t.Fatalf("wire bytes = %x, want %x", buf.Bytes(), expectedBytes)
	}

	got, err := ReadRawConsumerRecord(&buf)
	if err != nil {
		t.Fatalf("ReadRawConsumerRecord() err = %v", err)
	}
	if got.Offset != want.Offset || !bytes.Equal(got.Key, want.Key) || !bytes.Equal(got.Value, want.Value) {
		t.Errorf("got %+v, want %+v", got, want)
	}
}
