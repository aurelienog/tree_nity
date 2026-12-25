package consumer

import (
	"errors"
	"regexp"
)

var (
	clientIDRegex = regexp.MustCompile(`^[a-zA-Z0-9_.-]{1,32}$`)
	topicRegex    = regexp.MustCompile(`^[a-zA-Z0-9_.-]{1,32}$`)
)

var (
	ErrInvalidClientID = errors.New("invalid client ID")
	ErrInvalidTopic    = errors.New("invalid topic")
	ErrNilMetadata     = errors.New("metadata cannot be nil")
)

// Metadata represents the server-side metadata of a consumer.
type Metadata struct {
	ClientID string `json:"client"`
	Topic    string `json:"topic"`
	Offset   uint32 `json:"offset"`
	Prefix   string `json:"prefix"`
	IPCPath  string `json:"ipc"`
}

// Validate checks whether the metadata fields are valid.
func (m *Metadata) Validate() error {
	if m == nil {
		return ErrNilMetadata
	}

	if !clientIDRegex.MatchString(m.ClientID) {
		return ErrInvalidClientID
	}

	if !topicRegex.MatchString(m.Topic) {
		return ErrInvalidTopic
	}

	return nil
}
