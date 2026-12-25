package ipc

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"tree_nity/internal/config"
)

func TestConcurrentClientServerFIFO(t *testing.T) {
	dir := t.TempDir()
	mainPath := filepath.Join(dir, "treenity.server.test")

	serverFIFO, err := OpenServerFIFO(mainPath)
	if err != nil {
		t.Fatalf("OpenServerFIFO() err = %v", err)
	}
	defer CloseAndRemove(serverFIFO, mainPath)

	const numClients = 10
	const reqsPerClient = 10
	totalReqs := numClients * reqsPerClient

	// Mock server goroutine reading from Main FIFO and replying to each client's Reply FIFO.
	serverDone := make(chan error, 1)
	go func() {
		for i := 0; i < totalReqs; i++ {
			req, err := ReadRequest(serverFIFO)
			if err != nil {
				serverDone <- fmt.Errorf("ReadRequest %d: %w", i, err)
				return
			}
			resp := Response{
				ExitCode: config.ExitSuccess,
				Offset:   req.Offset,
				Payload:  append([]byte("echo:"), req.Key...),
			}
			if err := SendResponse(req.ReplyPath, resp); err != nil {
				serverDone <- fmt.Errorf("SendResponse %d: %w", i, err)
				return
			}
		}
		serverDone <- nil
	}()

	var wg sync.WaitGroup
	errCh := make(chan error, numClients)

	for c := 0; c < numClients; c++ {
		wg.Add(1)
		go func(clientNum int) {
			defer wg.Done()

			rc, err := NewReplyChannelInDir(dir)
			if err != nil {
				errCh <- fmt.Errorf("client %d NewReplyChannel: %w", clientNum, err)
				return
			}
			defer rc.Close()

			for r := 0; r < reqsPerClient; r++ {
				key := []byte(fmt.Sprintf("c%d.msg%d", clientNum, r))
				req := Request{
					Op:     OpProduce,
					Topic:  "events",
					Offset: uint32(clientNum*100 + r),
					Key:    key,
					Value:  []byte("payload"),
				}
				resp, err := rc.Call(mainPath, req, 2*time.Second)
				if err != nil {
					errCh <- fmt.Errorf("client %d req %d Call: %w", clientNum, r, err)
					return
				}
				wantPayload := append([]byte("echo:"), key...)
				if resp.ExitCode != config.ExitSuccess || resp.Offset != req.Offset || !bytes.Equal(resp.Payload, wantPayload) {
					errCh <- fmt.Errorf("client %d req %d mismatch: got %+v", clientNum, r, resp)
					return
				}
			}
		}(c)
	}

	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Error(err)
	}
	if err := <-serverDone; err != nil {
		t.Fatalf("server loop error: %v", err)
	}
}

func TestInvalidAndDisconnectedFIFO(t *testing.T) {
	dir := t.TempDir()

	// 1. Non-existent path -> ErrInvalidIPC
	missing := filepath.Join(dir, "missing.fifo")
	if err := SendRequest(missing, Request{Op: OpList}); !errors.Is(err, ErrInvalidIPC) {
		t.Errorf("missing path: err = %v, want %v", err, ErrInvalidIPC)
	}

	// 2. Regular file (not a FIFO) -> ErrInvalidIPC
	regFile := filepath.Join(dir, "regular.txt")
	if err := os.WriteFile(regFile, []byte("hi"), 0600); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	if err := SendRequest(regFile, Request{Op: OpList}); !errors.Is(err, ErrInvalidIPC) {
		t.Errorf("regular file: err = %v, want %v", err, ErrInvalidIPC)
	}

	// 3. Orphan FIFO with no server reader -> ErrServerDisconnected immediately (ENXIO)
	orphan := filepath.Join(dir, "orphan.fifo")
	if err := CreateFIFO(orphan); err != nil {
		t.Fatalf("CreateFIFO: %v", err)
	}
	defer RemoveFIFO(orphan)

	if err := SendRequest(orphan, Request{Op: OpList}); !errors.Is(err, ErrServerDisconnected) {
		t.Errorf("orphan fifo: err = %v, want %v", err, ErrServerDisconnected)
	}
}

func TestConsumerFIFODeliveryShutdownAndEOF(t *testing.T) {
	dir := t.TempDir()
	consumerPath := filepath.Join(dir, "treenity.server.1337.client0")

	// Server creates and holds Consumer FIFO open (O_RDWR|O_NONBLOCK)
	serverSide, err := OpenServerFIFO(consumerPath)
	if err != nil {
		t.Fatalf("OpenServerFIFO: %v", err)
	}

	// Server can queue a replay message even BEFORE consumer opens the FIFO!
	wantMsg := ConsumerPacket{
		Op:     OpDeliver,
		Offset: 3,
		Key:    []byte("user.create"),
		Value:  []byte(`{"age":25}`),
	}
	if err := WriteConsumerPacket(serverSide, wantMsg); err != nil {
		t.Fatalf("WriteConsumerPacket(deliver): %v", err)
	}

	// Consumer opens FIFO for reading (O_RDONLY|O_NONBLOCK)
	clientSide, err := OpenConsumerFIFORead(consumerPath)
	if err != nil {
		t.Fatalf("OpenConsumerFIFORead: %v", err)
	}
	defer clientSide.Close()

	// Consumer receives queued message
	got1, err := ReadConsumerPacket(clientSide)
	if err != nil {
		t.Fatalf("ReadConsumerPacket(1): %v", err)
	}
	if got1.Op != OpDeliver || got1.Offset != 3 || !bytes.Equal(got1.Key, wantMsg.Key) || !bytes.Equal(got1.Value, wantMsg.Value) {
		t.Fatalf("got1 = %+v, want %+v", got1, wantMsg)
	}

	// Server sends OpShutdown sentinel for graceful shutdown (exit code 0)
	if err := WriteConsumerPacket(serverSide, ConsumerPacket{Op: OpShutdown}); err != nil {
		t.Fatalf("WriteConsumerPacket(shutdown): %v", err)
	}
	got2, err := ReadConsumerPacket(clientSide)
	if err != nil {
		t.Fatalf("ReadConsumerPacket(2): %v", err)
	}
	if got2.Op != OpShutdown {
		t.Fatalf("got2.Op = %d, want OpShutdown", got2.Op)
	}

	// If server closes/dies abruptly, consumer gets io.EOF (detects server disconnect)
	if err := CloseAndRemove(serverSide, consumerPath); err != nil {
		t.Fatalf("CloseAndRemove: %v", err)
	}
	if _, err := ReadConsumerPacket(clientSide); !errors.Is(err, io.EOF) {
		t.Errorf("after server close: err = %v, want io.EOF", err)
	}

	// Verify cleanup actually deleted the FIFO and is idempotent
	if IsFIFO(consumerPath) {
		t.Errorf("FIFO %s still exists after CloseAndRemove", consumerPath)
	}
	if err := RemoveFIFO(consumerPath); err != nil {
		t.Errorf("second RemoveFIFO should be nil, got %v", err)
	}
}
