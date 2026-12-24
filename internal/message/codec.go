package message

import (
	"bytes"
	"encoding/binary"
	"errors"
	"io"

	"tree_nity/internal/config"
)

var (
	// ErrIncompleteRecord indicates EOF was reached in the middle of a binary record.
	ErrIncompleteRecord = errors.New("incomplete binary record at EOF")

	// ErrInvalidRecord indicates malformed binary metadata (e.g. negative size).
	ErrInvalidRecord = errors.New("invalid binary record")

	// ErrInvalidTextFormat indicates a text line is missing the ':' separator.
	ErrInvalidTextFormat = errors.New("invalid text message format (expected key:body)")
)

// ParseTextLine parses a single "key:body" line (without trailing newline) into a Message.
// It splits on the first ':' so bodies like JSON can contain additional colons.
func ParseTextLine(line []byte) (Message, error) {
	idx := bytes.IndexByte(line, ':')
	if idx < 0 {
		return Message{}, ErrInvalidTextFormat
	}
	return New(line[:idx], line[idx+1:])
}

// WriteTextRecord writes a Message in text format "key:body\n".
func WriteTextRecord(w io.Writer, msg Message) error {
	if err := msg.Validate(); err != nil {
		return err
	}
	buf := make([]byte, 0, len(msg.Key)+1+len(msg.Value)+1)
	buf = append(buf, msg.Key...)
	buf = append(buf, ':')
	buf = append(buf, msg.Value...)
	buf = append(buf, '\n')
	_, err := w.Write(buf)
	return err
}

// WriteRawProducerRecord writes [keysize:int32][key][valuesize:int32][value] in little-endian.
func WriteRawProducerRecord(w io.Writer, msg Message) error {
	if err := msg.Validate(); err != nil {
		return err
	}
	total := 4 + len(msg.Key) + 4 + len(msg.Value)
	buf := make([]byte, total)

	binary.LittleEndian.PutUint32(buf[0:4], uint32(len(msg.Key)))
	copy(buf[4:4+len(msg.Key)], msg.Key)

	valSizePos := 4 + len(msg.Key)
	binary.LittleEndian.PutUint32(buf[valSizePos:valSizePos+4], uint32(len(msg.Value)))
	copy(buf[valSizePos+4:], msg.Value)

	_, err := w.Write(buf)
	return err
}

// ReadRawProducerRecord reads one producer binary record from r.
// Returns io.EOF only if EOF occurs cleanly on a record boundary.
func ReadRawProducerRecord(r io.Reader) (Message, error) {
	var lenBuf [4]byte
	if _, err := io.ReadFull(r, lenBuf[:]); err != nil {
		if errors.Is(err, io.EOF) {
			return Message{}, io.EOF
		}
		if errors.Is(err, io.ErrUnexpectedEOF) {
			return Message{}, ErrIncompleteRecord
		}
		return Message{}, err
	}

	keySize := int32(binary.LittleEndian.Uint32(lenBuf[:]))
	if keySize < 0 {
		return Message{}, ErrInvalidRecord
	}
	if int(keySize) > config.MaxPayloadSize {
		return Message{}, ErrMessageTooLarge
	}

	key := make([]byte, keySize)
	if _, err := io.ReadFull(r, key); err != nil {
		return Message{}, mapPartialEOF(err)
	}

	if _, err := io.ReadFull(r, lenBuf[:]); err != nil {
		return Message{}, mapPartialEOF(err)
	}

	valSize := int32(binary.LittleEndian.Uint32(lenBuf[:]))
	if valSize < 0 {
		return Message{}, ErrInvalidRecord
	}
	if int(keySize)+int(valSize) > config.MaxPayloadSize {
		return Message{}, ErrMessageTooLarge
	}

	val := make([]byte, valSize)
	if _, err := io.ReadFull(r, val); err != nil {
		return Message{}, mapPartialEOF(err)
	}

	return Message{
		Key:   key,
		Value: val,
	}, nil
}

// WriteRawConsumerRecord writes [offset:int32][keysize:int32][key][valuesize:int32][value] in little-endian.
func WriteRawConsumerRecord(w io.Writer, msg Message) error {
	if err := msg.Validate(); err != nil {
		return err
	}
	total := 4 + 4 + len(msg.Key) + 4 + len(msg.Value)
	buf := make([]byte, total)

	binary.LittleEndian.PutUint32(buf[0:4], msg.Offset)
	binary.LittleEndian.PutUint32(buf[4:8], uint32(len(msg.Key)))
	copy(buf[8:8+len(msg.Key)], msg.Key)

	valSizePos := 8 + len(msg.Key)
	binary.LittleEndian.PutUint32(buf[valSizePos:valSizePos+4], uint32(len(msg.Value)))
	copy(buf[valSizePos+4:], msg.Value)

	_, err := w.Write(buf)
	return err
}

// ReadRawConsumerRecord reads one consumer binary record from r.
// Returns io.EOF only if EOF occurs cleanly on a record boundary.
func ReadRawConsumerRecord(r io.Reader) (Message, error) {
	var offsetBuf [4]byte
	if _, err := io.ReadFull(r, offsetBuf[:]); err != nil {
		if errors.Is(err, io.EOF) {
			return Message{}, io.EOF
		}
		if errors.Is(err, io.ErrUnexpectedEOF) {
			return Message{}, ErrIncompleteRecord
		}
		return Message{}, err
	}

	msg, err := ReadRawProducerRecord(r)
	if err != nil {
		if errors.Is(err, io.EOF) {
			return Message{}, ErrIncompleteRecord
		}
		return Message{}, err
	}
	msg.Offset = binary.LittleEndian.Uint32(offsetBuf[:])
	return msg, nil
}

func mapPartialEOF(err error) error {
	if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
		return ErrIncompleteRecord
	}
	return err
}
