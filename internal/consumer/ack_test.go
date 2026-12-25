package consumer

import (
	"errors"
	"math"
	"testing"
)

// ResolveOffset tests

func TestResolveOffsetNewConsumer(t *testing.T) {
	c := NewConsumer(Metadata{
		ClientID: "client_01",
		Topic:    "orders",
	})

	offset, err := ResolveOffset(c, nil)

	if err != nil {
		t.Fatalf("expected no error, got %v", err)
	}

	if offset != 0 {
		t.Errorf("expected offset 0, got %d", offset)
	}
}

func TestResolveOffsetStoredOffset(t *testing.T) {
	c := NewConsumer(Metadata{
		ClientID: "client_01",
		Topic:    "orders",
		Offset:   15,
	})

	offset, err := ResolveOffset(c, nil)

	if err != nil {
		t.Fatalf("expected no error, got %v", err)
	}

	if offset != 15 {
		t.Errorf("expected offset 15, got %d", offset)
	}
}

func TestResolveOffsetCustomOffset(t *testing.T) {
	c := NewConsumer(Metadata{
		ClientID: "client_01",
		Topic:    "orders",
		Offset:   15,
	})

	customOffset := uint32(5)

	offset, err := ResolveOffset(c, &customOffset)

	if err != nil {
		t.Fatalf("expected no error, got %v", err)
	}

	if offset != 5 {
		t.Errorf("expected offset 5, got %d", offset)
	}

	if c.GetOffset() != 5 {
		t.Errorf("expected stored offset 5, got %d", c.GetOffset())
	}
}

func TestResolveOffsetCustomZero(t *testing.T) {
	c := NewConsumer(Metadata{
		ClientID: "client_01",
		Topic:    "orders",
		Offset:   15,
	})

	customOffset := uint32(0)

	offset, err := ResolveOffset(c, &customOffset)

	if err != nil {
		t.Fatalf("expected no error, got %v", err)
	}

	if offset != 0 {
		t.Errorf("expected offset 0, got %d", offset)
	}

	if c.GetOffset() != 0 {
		t.Errorf("expected stored offset 0, got %d", c.GetOffset())
	}
}

func TestResolveOffsetNilConsumer(t *testing.T) {
	offset, err := ResolveOffset(nil, nil)

	if !errors.Is(err, ErrNilConsumer) {
		t.Fatalf("expected ErrNilConsumer, got %v", err)
	}

	if offset != 0 {
		t.Errorf("expected offset 0, got %d", offset)
	}
}

// Commit tests

func TestCommitValidAck(t *testing.T) {
	c := NewConsumer(Metadata{
		ClientID: "client_01",
		Topic:    "orders",
		Offset:   10,
	})

	err := Commit(c, 10)

	if err != nil {
		t.Fatalf("expected no error, got %v", err)
	}

	if c.GetOffset() != 11 {
		t.Errorf("expected offset 11, got %d", c.GetOffset())
	}
}

func TestCommitDuplicateAck(t *testing.T) {
	c := NewConsumer(Metadata{
		ClientID: "client_01",
		Topic:    "orders",
		Offset:   11,
	})

	err := Commit(c, 10)

	if !errors.Is(err, ErrInvalidAck) {
		t.Fatalf("expected ErrInvalidAck, got %v", err)
	}

	if c.GetOffset() != 11 {
		t.Errorf("expected offset to remain 11, got %d", c.GetOffset())
	}
}

func TestCommitFutureAck(t *testing.T) {
	c := NewConsumer(Metadata{
		ClientID: "client_01",
		Topic:    "orders",
		Offset:   10,
	})

	err := Commit(c, 15)

	if !errors.Is(err, ErrInvalidAck) {
		t.Fatalf("expected ErrInvalidAck, got %v", err)
	}

	if c.GetOffset() != 10 {
		t.Errorf("expected offset to remain 10, got %d", c.GetOffset())
	}
}

func TestCommitPastAck(t *testing.T) {
	c := NewConsumer(Metadata{
		ClientID: "client_01",
		Topic:    "orders",
		Offset:   10,
	})

	err := Commit(c, 9)

	if !errors.Is(err, ErrInvalidAck) {
		t.Fatalf("expected ErrInvalidAck, got %v", err)
	}

	if c.GetOffset() != 10 {
		t.Errorf("expected offset to remain 10, got %d", c.GetOffset())
	}
}

func TestCommitNilConsumer(t *testing.T) {
	err := Commit(nil, 10)

	if !errors.Is(err, ErrNilConsumer) {
		t.Fatalf("expected ErrNilConsumer, got %v", err)
	}
}

func TestCommitMaxUint32(t *testing.T) {
	c := NewConsumer(Metadata{
		ClientID: "client_01",
		Topic:    "orders",
		Offset:   math.MaxUint32,
	})

	err := Commit(c, math.MaxUint32)

	if !errors.Is(err, ErrOffsetOverflow) {
		t.Fatalf("expected ErrOffsetOverflow, got %v", err)
	}

	if c.GetOffset() != math.MaxUint32 {
		t.Errorf("expected offset to remain MaxUint32, got %d", c.GetOffset())
	}
}
