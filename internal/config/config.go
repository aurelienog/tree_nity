package config

import "time"

const (
	// MaxPayloadSize is the maximum allowed size in bytes for key + value (excluding metadata).
	MaxPayloadSize = 1024

	// MaxNameLength is the maximum allowed length for topic names and client IDs.
	MaxNameLength = 32

	// MaxPacketSize matches Linux PIPE_BUF to guarantee atomic writes on FIFOs.
	MaxPacketSize = 4096

	// ShutdownTimeout is the maximum time the server waits for pending client ACKs on shutdown.
	ShutdownTimeout = 5 * time.Second
)

// Exit codes specified by the subject (precedence: 1 > 3 > 2).
const (
	ExitSuccess       = 0
	ExitGeneralError  = 1
	ExitTopicError    = 2
	ExitIPCError      = 3
)
