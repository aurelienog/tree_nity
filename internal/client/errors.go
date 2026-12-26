package client

import "errors"

var (
	ErrMissingIPCIdentifier = errors.New("missing IPC identifier")
	ErrInvalidCommand       = errors.New("invalid command")
	ErrUnsupportedCommand   = errors.New("unsupported command")

	ErrClientIPC          = errors.New("IPC communication failed")
	ErrServerDisconnected = errors.New("server disconnected")
)

// ServerError represents an error returned by the server.
type ServerError struct {
	ExitCode uint8
	Message  string
}

func (e *ServerError) Error() string {
	return e.Message
}
