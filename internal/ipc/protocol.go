package ipc

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"

	"tree_nity/internal/config"
)

// OpCode identifies the type of internal IPC packet.
type OpCode uint8

const (
	OpCreate      OpCode = 1
	OpList        OpCode = 2
	OpInfo        OpCode = 3
	OpTopicExists OpCode = 4
	OpProduce     OpCode = 5
	OpSubscribe   OpCode = 6
	OpAck         OpCode = 7
	OpDisconnect  OpCode = 8

	// Packets sent from server to consumer on its dedicated Consumer FIFO.
	OpDeliver  OpCode = 9
	OpShutdown OpCode = 10
)

var frameMagic = [4]byte{'T', 'R', 'N', 'Y'}

var (
	// ErrPacketTooLarge is returned when an encoded request exceeds PIPE_BUF (4096 bytes).
	ErrPacketTooLarge = errors.New("ipc packet exceeds PIPE_BUF (4096 bytes)")

	// ErrMalformedPacket is returned when a binary IPC packet cannot be decoded.
	ErrMalformedPacket = errors.New("malformed ipc packet")
)

// Request is sent from any client to the server's Main IPC FIFO.
type Request struct {
	Op        OpCode
	ReplyPath string // empty for one-way requests like ACK
	Topic     string
	ClientID  string
	Prefix    string
	HasOffset bool
	Offset    uint32
	ClientPID uint32 // OS PID of the sending client (auto-filled by SendRequest)
	Key       []byte
	Value     []byte
}

// Response is sent from the server back to a client's temporary Reply FIFO.
type Response struct {
	ExitCode    uint8 // 0 = OK, 1 = General, 2 = Topic/Client, 3 = IPC
	Offset      uint32
	ConsumerIPC string
	ErrMsg      string
	Payload     []byte // e.g., comma-separated topics or info JSON
}

// ConsumerPacket is sent from the server to a subscribed consumer's dedicated FIFO.
type ConsumerPacket struct {
	Op     OpCode // OpDeliver or OpShutdown
	Offset uint32
	Key    []byte
	Value  []byte
}

// EncodeRequest serializes a Request into a single magic+length-prefixed buffer <= PIPE_BUF.
func EncodeRequest(req Request) ([]byte, error) {
	bodyLen := 1 + // Op
		1 + // HasOffset flag
		4 + // Offset
		4 + // ClientPID
		2 + len(req.ReplyPath) +
		2 + len(req.Topic) +
		2 + len(req.ClientID) +
		2 + len(req.Prefix) +
		4 + len(req.Key) +
		4 + len(req.Value)

	totalLen := 8 + bodyLen
	if totalLen > config.MaxPacketSize {
		return nil, fmt.Errorf("%w: %d bytes", ErrPacketTooLarge, totalLen)
	}

	buf := make([]byte, totalLen)
	copy(buf[0:4], frameMagic[:])
	binary.LittleEndian.PutUint32(buf[4:8], uint32(bodyLen))

	pos := 8
	buf[pos] = byte(req.Op)
	pos++

	if req.HasOffset {
		buf[pos] = 1
	}
	pos++

	binary.LittleEndian.PutUint32(buf[pos:pos+4], req.Offset)
	pos += 4

	binary.LittleEndian.PutUint32(buf[pos:pos+4], req.ClientPID)
	pos += 4

	pos = writeString16(buf, pos, req.ReplyPath)
	pos = writeString16(buf, pos, req.Topic)
	pos = writeString16(buf, pos, req.ClientID)
	pos = writeString16(buf, pos, req.Prefix)
	pos = writeBytes32(buf, pos, req.Key)
	writeBytes32(buf, pos, req.Value)

	return buf, nil
}

// ReadRequest reads one framed Request from r.
func ReadRequest(r io.Reader) (Request, error) {
	body, err := readFrame(r, config.MaxPacketSize)
	if err != nil {
		return Request{}, err
	}
	return decodeRequestBody(body)
}

func decodeRequestBody(body []byte) (Request, error) {
	if len(body) < 10 {
		return Request{}, ErrMalformedPacket
	}

	var req Request
	pos := 0
	req.Op = OpCode(body[pos])
	pos++

	req.HasOffset = body[pos] != 0
	pos++

	req.Offset = binary.LittleEndian.Uint32(body[pos : pos+4])
	pos += 4

	req.ClientPID = binary.LittleEndian.Uint32(body[pos : pos+4])
	pos += 4

	var err error
	if req.ReplyPath, pos, err = readString16(body, pos); err != nil {
		return Request{}, err
	}
	if req.Topic, pos, err = readString16(body, pos); err != nil {
		return Request{}, err
	}
	if req.ClientID, pos, err = readString16(body, pos); err != nil {
		return Request{}, err
	}
	if req.Prefix, pos, err = readString16(body, pos); err != nil {
		return Request{}, err
	}
	if req.Key, pos, err = readBytes32(body, pos); err != nil {
		return Request{}, err
	}
	if req.Value, pos, err = readBytes32(body, pos); err != nil {
		return Request{}, err
	}
	if pos != len(body) {
		return Request{}, ErrMalformedPacket
	}
	return req, nil
}

// EncodeResponse serializes a Response into a framed buffer.
func EncodeResponse(resp Response) ([]byte, error) {
	bodyLen := 1 + // ExitCode
		4 + // Offset
		2 + len(resp.ConsumerIPC) +
		2 + len(resp.ErrMsg) +
		4 + len(resp.Payload)

	buf := make([]byte, 8+bodyLen)
	copy(buf[0:4], frameMagic[:])
	binary.LittleEndian.PutUint32(buf[4:8], uint32(bodyLen))

	pos := 8
	buf[pos] = resp.ExitCode
	pos++

	binary.LittleEndian.PutUint32(buf[pos:pos+4], resp.Offset)
	pos += 4

	pos = writeString16(buf, pos, resp.ConsumerIPC)
	pos = writeString16(buf, pos, resp.ErrMsg)
	writeBytes32(buf, pos, resp.Payload)

	return buf, nil
}

// ReadResponse reads one framed Response from r.
func ReadResponse(r io.Reader) (Response, error) {
	const maxResponseSize = 1 << 20
	body, err := readFrame(r, maxResponseSize)
	if err != nil {
		return Response{}, err
	}
	if len(body) < 5 {
		return Response{}, ErrMalformedPacket
	}

	var resp Response
	pos := 0
	resp.ExitCode = body[pos]
	pos++

	resp.Offset = binary.LittleEndian.Uint32(body[pos : pos+4])
	pos += 4

	if resp.ConsumerIPC, pos, err = readString16(body, pos); err != nil {
		return Response{}, err
	}
	if resp.ErrMsg, pos, err = readString16(body, pos); err != nil {
		return Response{}, err
	}
	if resp.Payload, pos, err = readBytes32(body, pos); err != nil {
		return Response{}, err
	}
	if pos != len(body) {
		return Response{}, ErrMalformedPacket
	}
	return resp, nil
}

// EncodeConsumerPacket serializes a message or shutdown sentinel for a Consumer FIFO.
func EncodeConsumerPacket(pkt ConsumerPacket) ([]byte, error) {
	bodyLen := 1 + // Op
		4 + // Offset
		4 + len(pkt.Key) +
		4 + len(pkt.Value)

	totalLen := 8 + bodyLen
	if totalLen > config.MaxPacketSize {
		return nil, fmt.Errorf("%w: %d bytes", ErrPacketTooLarge, totalLen)
	}

	buf := make([]byte, totalLen)
	copy(buf[0:4], frameMagic[:])
	binary.LittleEndian.PutUint32(buf[4:8], uint32(bodyLen))

	pos := 8
	buf[pos] = byte(pkt.Op)
	pos++

	binary.LittleEndian.PutUint32(buf[pos:pos+4], pkt.Offset)
	pos += 4

	pos = writeBytes32(buf, pos, pkt.Key)
	writeBytes32(buf, pos, pkt.Value)

	return buf, nil
}

// ReadConsumerPacket reads one framed ConsumerPacket from r.
func ReadConsumerPacket(r io.Reader) (ConsumerPacket, error) {
	body, err := readFrame(r, config.MaxPacketSize)
	if err != nil {
		return ConsumerPacket{}, err
	}
	if len(body) < 5 {
		return ConsumerPacket{}, ErrMalformedPacket
	}

	var pkt ConsumerPacket
	pos := 0
	pkt.Op = OpCode(body[pos])
	pos++

	pkt.Offset = binary.LittleEndian.Uint32(body[pos : pos+4])
	pos += 4

	if pkt.Key, pos, err = readBytes32(body, pos); err != nil {
		return ConsumerPacket{}, err
	}
	if pkt.Value, pos, err = readBytes32(body, pos); err != nil {
		return ConsumerPacket{}, err
	}
	if pos != len(body) {
		return ConsumerPacket{}, ErrMalformedPacket
	}
	return pkt, nil
}

func readFrame(r io.Reader, maxLen int) ([]byte, error) {
	// Resynchronize byte-by-byte until the 4-byte "TRNY" magic header is matched.
	var b [1]byte
	matched := 0
	for matched < len(frameMagic) {
		if _, err := io.ReadFull(r, b[:]); err != nil {
			return nil, err
		}
		if b[0] == frameMagic[matched] {
			matched++
		} else if b[0] == frameMagic[0] {
			matched = 1
		} else {
			matched = 0
		}
	}

	var lenBuf [4]byte
	if _, err := io.ReadFull(r, lenBuf[:]); err != nil {
		return nil, err
	}
	bodyLen := int(binary.LittleEndian.Uint32(lenBuf[:]))
	if bodyLen == 0 || bodyLen > maxLen {
		return nil, ErrMalformedPacket
	}
	body := make([]byte, bodyLen)
	if _, err := io.ReadFull(r, body); err != nil {
		return nil, err
	}
	return body, nil
}

func writeString16(buf []byte, pos int, s string) int {
	binary.LittleEndian.PutUint16(buf[pos:pos+2], uint16(len(s)))
	pos += 2
	copy(buf[pos:pos+len(s)], s)
	return pos + len(s)
}

func readString16(buf []byte, pos int) (string, int, error) {
	if pos+2 > len(buf) {
		return "", pos, ErrMalformedPacket
	}
	n := int(binary.LittleEndian.Uint16(buf[pos : pos+2]))
	pos += 2
	if pos+n > len(buf) {
		return "", pos, ErrMalformedPacket
	}
	return string(buf[pos : pos+n]), pos + n, nil
}

func writeBytes32(buf []byte, pos int, b []byte) int {
	binary.LittleEndian.PutUint32(buf[pos:pos+4], uint32(len(b)))
	pos += 4
	copy(buf[pos:pos+len(b)], b)
	return pos + len(b)
}

func readBytes32(buf []byte, pos int) ([]byte, int, error) {
	if pos+4 > len(buf) {
		return nil, pos, ErrMalformedPacket
	}
	n := int(binary.LittleEndian.Uint32(buf[pos : pos+4]))
	pos += 4
	if n < 0 || pos+n > len(buf) {
		return nil, pos, ErrMalformedPacket
	}
	out := make([]byte, n)
	copy(out, buf[pos:pos+n])
	return out, pos + n, nil
}
