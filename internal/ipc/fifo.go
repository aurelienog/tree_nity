package ipc

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync/atomic"
	"syscall"
	"time"
)

const (
	defaultWriteTimeout = 5 * time.Second
	defaultReadTimeout  = 10 * time.Second
)

var (
	// ErrInvalidIPC indicates the given IPC path does not exist or is not a FIFO (Exit Code 1).
	ErrInvalidIPC = errors.New("invalid IPC identifier")

	// ErrServerDisconnected indicates the server is unreachable or disconnected (Exit Code 3).
	ErrServerDisconnected = errors.New("server disconnected or unreachable")
)

var replyCounter uint64

// CreateFIFO creates a named pipe at path with 0600 permissions.
func CreateFIFO(path string) error {
	if err := syscall.Mkfifo(path, 0600); err != nil {
		return fmt.Errorf("mkfifo %s: %w", path, err)
	}
	return nil
}

// OpenServerFIFO creates (if needed) and opens a FIFO in O_RDWR|O_NONBLOCK mode
// so the server never blocks on open and never gets spurious EOF between clients.
func OpenServerFIFO(path string) (*os.File, error) {
	if err := RemoveFIFO(path); err != nil {
		return nil, err
	}
	if err := CreateFIFO(path); err != nil {
		return nil, err
	}
	f, err := os.OpenFile(path, os.O_RDWR|syscall.O_NONBLOCK, 0600)
	if err != nil {
		_ = RemoveFIFO(path)
		return nil, fmt.Errorf("open server fifo %s: %w", path, err)
	}
	return f, nil
}

// DrainFIFO discards any unread garbage bytes currently buffered in a non-blocking FIFO
// so the server can resynchronize after receiving malformed input.
func DrainFIFO(f *os.File) {
	if f == nil {
		return
	}
	var discard [4096]byte
	_ = f.SetReadDeadline(time.Now().Add(5 * time.Millisecond))
	for {
		if _, err := f.Read(discard[:]); err != nil {
			break
		}
	}
	_ = f.SetReadDeadline(time.Time{})
}

// SendRequest validates the Main FIFO and writes an encoded Request in a single atomic Write() <= PIPE_BUF.
func SendRequest(mainFIFOPath string, req Request) error {
	if !IsFIFO(mainFIFOPath) {
		return fmt.Errorf("%w: %s", ErrInvalidIPC, mainFIFOPath)
	}

	if req.ClientPID == 0 {
		req.ClientPID = uint32(os.Getpid())
	}

	packet, err := EncodeRequest(req)
	if err != nil {
		return err
	}

	f, err := os.OpenFile(mainFIFOPath, os.O_WRONLY|syscall.O_NONBLOCK, 0)
	if err != nil {
		return mapWriteOpenErr(err, mainFIFOPath)
	}
	defer f.Close()

	_ = f.SetWriteDeadline(time.Now().Add(defaultWriteTimeout))
	n, err := f.Write(packet)
	if err != nil {
		return mapWriteIOErr(err)
	}
	if n != len(packet) {
		return fmt.Errorf("%w: short write (%d/%d bytes)", ErrServerDisconnected, n, len(packet))
	}
	return nil
}

// SendResponse sends a Response from the server to a client's temporary Reply FIFO.
func SendResponse(replyPath string, resp Response) error {
	if replyPath == "" {
		return nil
	}
	if !IsFIFO(replyPath) {
		return fmt.Errorf("%w: %s", ErrInvalidIPC, replyPath)
	}
	packet, err := EncodeResponse(resp)
	if err != nil {
		return err
	}

	f, err := os.OpenFile(replyPath, os.O_WRONLY|syscall.O_NONBLOCK, 0)
	if err != nil {
		return mapWriteIOErr(err)
	}
	defer f.Close()

	_ = f.SetWriteDeadline(time.Now().Add(defaultWriteTimeout))
	return writeAll(f, packet)
}

// ReplyChannel manages a reusable temporary reply FIFO for client Request/Response calls.
type ReplyChannel struct {
	path string
	file *os.File
}

// NewReplyChannel creates and opens a temporary reply FIFO in os.TempDir().
func NewReplyChannel() (*ReplyChannel, error) {
	return NewReplyChannelInDir(os.TempDir())
}

// NewReplyChannelInDir creates and opens a temporary reply FIFO inside dir.
// Opening with O_RDWR|O_NONBLOCK before sending guarantees the server will never get ENXIO.
func NewReplyChannelInDir(dir string) (*ReplyChannel, error) {
	seq := atomic.AddUint64(&replyCounter, 1)
	path := filepath.Join(dir, fmt.Sprintf("treenity.reply.%d.%d", os.Getpid(), seq))

	if err := CreateFIFO(path); err != nil {
		return nil, err
	}
	f, err := os.OpenFile(path, os.O_RDWR|syscall.O_NONBLOCK, 0600)
	if err != nil {
		_ = RemoveFIFO(path)
		return nil, fmt.Errorf("open reply fifo %s: %w", path, err)
	}
	return &ReplyChannel{path: path, file: f}, nil
}

// Path returns the filesystem path of the temporary reply FIFO.
func (rc *ReplyChannel) Path() string {
	return rc.path
}

// Call sends req (filling ReplyPath automatically) to mainFIFOPath and waits for the Response.
func (rc *ReplyChannel) Call(mainFIFOPath string, req Request, timeout time.Duration) (Response, error) {
	if timeout <= 0 {
		timeout = defaultReadTimeout
	}
	req.ReplyPath = rc.path
	if err := SendRequest(mainFIFOPath, req); err != nil {
		return Response{}, err
	}
	return rc.ReadResponse(timeout)
}

// ReadResponse waits up to timeout for one Response on this reply channel.
func (rc *ReplyChannel) ReadResponse(timeout time.Duration) (Response, error) {
	if timeout > 0 {
		_ = rc.file.SetReadDeadline(time.Now().Add(timeout))
	}
	resp, err := ReadResponse(rc.file)
	if err != nil {
		if os.IsTimeout(err) {
			return Response{}, fmt.Errorf("%w: response timeout", ErrServerDisconnected)
		}
		return Response{}, err
	}
	return resp, nil
}

// Close closes and removes the temporary reply FIFO.
func (rc *ReplyChannel) Close() error {
	if rc == nil {
		return nil
	}
	return CloseAndRemove(rc.file, rc.path)
}

// OpenConsumerFIFORead opens an existing dedicated Consumer FIFO on the client side (O_RDONLY|O_NONBLOCK).
// If the server dies abruptly, ReadConsumerPacket returns io.EOF immediately.
func OpenConsumerFIFORead(path string) (*os.File, error) {
	if !IsFIFO(path) {
		return nil, fmt.Errorf("%w: %s", ErrInvalidIPC, path)
	}
	f, err := os.OpenFile(path, os.O_RDONLY|syscall.O_NONBLOCK, 0)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrServerDisconnected, err)
	}
	return f, nil
}

// WriteConsumerPacket writes one ConsumerPacket atomically to a server-held Consumer FIFO.
func WriteConsumerPacket(f *os.File, pkt ConsumerPacket) error {
	return WriteConsumerPacketWithTimeout(f, pkt, defaultWriteTimeout)
}

// WriteConsumerPacketWithTimeout writes one ConsumerPacket with a custom write deadline.
func WriteConsumerPacketWithTimeout(f *os.File, pkt ConsumerPacket, timeout time.Duration) error {
	if timeout <= 0 {
		timeout = defaultWriteTimeout
	}
	packet, err := EncodeConsumerPacket(pkt)
	if err != nil {
		return err
	}
	_ = f.SetWriteDeadline(time.Now().Add(timeout))
	n, err := f.Write(packet)
	if err != nil {
		return mapWriteIOErr(err)
	}
	if n != len(packet) {
		return fmt.Errorf("%w: short consumer write (%d/%d bytes)", ErrServerDisconnected, n, len(packet))
	}
	return nil
}

func writeAll(f *os.File, data []byte) error {
	for len(data) > 0 {
		n, err := f.Write(data)
		if err != nil {
			return mapWriteIOErr(err)
		}
		data = data[n:]
	}
	return nil
}

func mapWriteOpenErr(err error, path string) error {
	if errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("%w: %s", ErrInvalidIPC, path)
	}
	if errors.Is(err, syscall.ENXIO) {
		return fmt.Errorf("%w: no reader on %s", ErrServerDisconnected, path)
	}
	return fmt.Errorf("%w: %v", ErrServerDisconnected, err)
}

func mapWriteIOErr(err error) error {
	if errors.Is(err, syscall.EPIPE) || errors.Is(err, syscall.ENXIO) || os.IsTimeout(err) {
		return fmt.Errorf("%w: %v", ErrServerDisconnected, err)
	}
	return err
}
