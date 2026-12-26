package client

import "errors"

var (
	ErrMissingIPCIdentifier = errors.New("missing IPC identifier")
	ErrInvalidCommand       = errors.New("invalid command")
	ErrUnsupportedCommand   = errors.New("unsupported command")

	ErrInvalidIPC         = errors.New("invalid IPC identifier")
	ErrClientIPC          = errors.New("IPC communication failed")
	ErrServerDisconnected = errors.New("server disconnected")

	ErrIncompleteRawMessage = errors.New("incomplete raw message")
)

// ServerError represents an error returned by the server.
type ServerError struct {
	ExitCode uint8
	Message  string
}

func (e *ServerError) Error() string {
	return e.Message
}
