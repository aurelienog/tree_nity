package consumer

import (
	"errors"
	"strings"
	"testing"
)

func TestMetadataValidate(t *testing.T) {
	tests := []struct {
		name     string
		metadata *Metadata
		wantErr  error
	}{
		{
			name: "valid metadata",
			metadata: &Metadata{
				ClientID: "client_01",
				Topic:    "orders",
				Offset:   0,
				Prefix:   "order",
				IPCPath:  "/tmp/client_01",
			},
			wantErr: nil,
		},
		{
			name: "empty client ID",
			metadata: &Metadata{
				ClientID: "",
				Topic:    "orders",
			},
			wantErr: ErrInvalidClientID,
		},
		{
			name: "invalid client ID characters",
			metadata: &Metadata{
				ClientID: "client@01",
				Topic:    "orders",
			},
			wantErr: ErrInvalidClientID,
		},
		{
			name: "client ID too long",
			metadata: &Metadata{
				ClientID: strings.Repeat("a", 33),
				Topic:    "orders",
			},
			wantErr: ErrInvalidClientID,
		},
		{
			name: "empty topic",
			metadata: &Metadata{
				ClientID: "client_01",
				Topic:    "",
			},
			wantErr: ErrInvalidTopic,
		},
		{
			name:     "nil metadata",
			metadata: nil,
			wantErr:  ErrNilMetadata,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := tt.metadata.Validate()

			if tt.wantErr == nil {
				if err != nil {
					t.Errorf("Validate() returned unexpected error: %v", err)
				}
				return
			}

			if err == nil {
				t.Fatalf("Validate() expected error %v, got nil", tt.wantErr)
			}

			if !errors.Is(err, tt.wantErr) {
				t.Errorf("Validate() error = %v, want %v", err, tt.wantErr)
			}
		})
	}
}
