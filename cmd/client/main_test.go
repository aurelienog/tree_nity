package main

import (
	"errors"
	"testing"

	"tree_nity/internal/client"
	"tree_nity/internal/config"
)

func TestGetExitCode(t *testing.T) {
	tests := []struct {
		name     string
		err      error
		expected int
	}{
		{
			name:     "server error",
			err:      &client.ServerError{ExitCode: 2, Message: "topic not found"},
			expected: 2,
		},
		{
			name:     "server disconnected",
			err:      client.ErrServerDisconnected,
			expected: config.ExitIPCError,
		},
		{
			name:     "client IPC error",
			err:      client.ErrClientIPC,
			expected: config.ExitGeneralError,
		},
		{
			name:     "other error",
			err:      errors.New("unexpected error"),
			expected: config.ExitGeneralError,
		},
		{
			name:     "invalid IPC identifier",
			err:      client.ErrInvalidIPC,
			expected: config.ExitGeneralError,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := getExitCode(tt.err)

			if got != tt.expected {
				t.Errorf("expected exit code %d, got %d", tt.expected, got)
			}
		})
	}
}
