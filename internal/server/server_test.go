package server

import (
	"encoding/json"
	"path/filepath"
	"testing"
	"time"

	"tree_nity/internal/config"
	"tree_nity/internal/consumer"
	"tree_nity/internal/ipc"
)

func startTestServer(t *testing.T) (*Server, string, chan error) {
	t.Helper()
	dir := t.TempDir()
	mainPath := filepath.Join(dir, "treenity.server.test")

	srv := NewWithPath(mainPath)
	if err := srv.Start(); err != nil {
		t.Fatalf("Start() err = %v", err)
	}

	done := make(chan error, 1)
	go func() {
		done <- srv.Serve()
	}()

	return srv, dir, done
}

// TestSubjectOfficialScenario reproduces Figure VIII.1 (pages 20-21 of treenity.pdf) end-to-end.
func TestSubjectOfficialScenario(t *testing.T) {
	srv, dir, done := startTestServer(t)
	defer func() {
		srv.ShutdownWithTimeout(200 * time.Millisecond)
		<-done
	}()

	rc, err := ipc.NewReplyChannelInDir(dir)
	if err != nil {
		t.Fatalf("NewReplyChannel: %v", err)
	}
	defer rc.Close()

	// 1. Create topic "user_events" and "orders"
	resp, err := rc.Call(srv.IPCPath(), ipc.Request{Op: ipc.OpCreate, Topic: "user_events"}, 2*time.Second)
	if err != nil || resp.ExitCode != config.ExitSuccess {
		t.Fatalf("create user_events failed: resp=%+v err=%v", resp, err)
	}
	resp, err = rc.Call(srv.IPCPath(), ipc.Request{Op: ipc.OpCreate, Topic: "orders"}, 2*time.Second)
	if err != nil || resp.ExitCode != config.ExitSuccess {
		t.Fatalf("create orders failed: resp=%+v err=%v", resp, err)
	}

	// Duplicate topic -> Exit Code 2
	resp, err = rc.Call(srv.IPCPath(), ipc.Request{Op: ipc.OpCreate, Topic: "user_events"}, 2*time.Second)
	if err != nil || resp.ExitCode != config.ExitTopicError {
		t.Fatalf("duplicate create: want exit 2, got resp=%+v err=%v", resp, err)
	}

	// 2. List topics -> "user_events,orders"
	resp, err = rc.Call(srv.IPCPath(), ipc.Request{Op: ipc.OpList}, 2*time.Second)
	if err != nil || resp.ExitCode != config.ExitSuccess || string(resp.Payload) != "user_events,orders" {
		t.Fatalf("list: got payload=%q resp=%+v err=%v", string(resp.Payload), resp, err)
	}

	// 3. Subscribe client0 to user_events with --prefix user.create
	subResp, err := rc.Call(srv.IPCPath(), ipc.Request{
		Op:       ipc.OpSubscribe,
		Topic:    "user_events",
		ClientID: "client0",
		Prefix:   "user.create",
	}, 2*time.Second)
	if err != nil || subResp.ExitCode != config.ExitSuccess {
		t.Fatalf("subscribe failed: resp=%+v err=%v", subResp, err)
	}

	// Duplicate active subscriber -> Exit Code 2
	dupResp, err := rc.Call(srv.IPCPath(), ipc.Request{
		Op:       ipc.OpSubscribe,
		Topic:    "user_events",
		ClientID: "client0",
	}, 2*time.Second)
	if err != nil || dupResp.ExitCode != config.ExitTopicError {
		t.Fatalf("duplicate subscribe: want exit 2, got resp=%+v err=%v", dupResp, err)
	}

	consumerFIFO, err := ipc.OpenConsumerFIFORead(subResp.ConsumerIPC)
	if err != nil {
		t.Fatalf("OpenConsumerFIFORead: %v", err)
	}
	defer consumerFIFO.Close()

	// 4. Produce the 4 messages from the subject example
	msgs := []struct {
		key, val string
	}{
		{"user.create", `{"user":"reach","age":25}`},
		{"user.update", `{"user":"norminet","age":42}`},
		{"user.delete", `{"user":"froz","age":24}`},
		{"user.create", `{"user":"moulinette","age":1337}`},
	}
	for i, m := range msgs {
		pResp, err := rc.Call(srv.IPCPath(), ipc.Request{
			Op:    ipc.OpProduce,
			Topic: "user_events",
			Key:   []byte(m.key),
			Value: []byte(m.val),
		}, 2*time.Second)
		if err != nil || pResp.ExitCode != config.ExitSuccess || pResp.Offset != uint32(i) {
			t.Fatalf("produce %d failed: resp=%+v err=%v", i, pResp, err)
		}
	}

	// 5. Consumer receives ONLY the 2 matching messages (offsets 0 and 3) and commits N+1
	pkt1, err := ipc.ReadConsumerPacket(consumerFIFO)
	if err != nil || pkt1.Op != ipc.OpDeliver || pkt1.Offset != 0 || string(pkt1.Value) != `{"user":"reach","age":25}` {
		t.Fatalf("pkt1 mismatch: pkt=%+v err=%v", pkt1, err)
	}
	if err := ipc.SendRequest(srv.IPCPath(), ipc.Request{
		Op:       ipc.OpAck,
		ClientID: "client0",
		Topic:    "user_events",
		Offset:   pkt1.Offset + 1,
	}); err != nil {
		t.Fatalf("ACK 1 failed: %v", err)
	}

	pkt2, err := ipc.ReadConsumerPacket(consumerFIFO)
	if err != nil || pkt2.Op != ipc.OpDeliver || pkt2.Offset != 3 || string(pkt2.Value) != `{"user":"moulinette","age":1337}` {
		t.Fatalf("pkt2 mismatch: pkt=%+v err=%v", pkt2, err)
	}
	if err := ipc.SendRequest(srv.IPCPath(), ipc.Request{
		Op:       ipc.OpAck,
		ClientID: "client0",
		Topic:    "user_events",
		Offset:   pkt2.Offset + 1,
	}); err != nil {
		t.Fatalf("ACK 2 failed: %v", err)
	}

	// 6. Query info client0 -> must have offset == 4!
	infoResp, err := rc.Call(srv.IPCPath(), ipc.Request{
		Op:       ipc.OpInfo,
		ClientID: "client0",
	}, 2*time.Second)
	if err != nil || infoResp.ExitCode != config.ExitSuccess {
		t.Fatalf("info client0 failed: resp=%+v err=%v", infoResp, err)
	}

	var meta consumer.Metadata
	if err := json.Unmarshal(infoResp.Payload, &meta); err != nil {
		t.Fatalf("unmarshal info JSON %q: %v", string(infoResp.Payload), err)
	}
	if meta.ClientID != "client0" || meta.Topic != "user_events" || meta.Offset != 4 || meta.Prefix != "user.create" || meta.IPCPath != subResp.ConsumerIPC {
		t.Fatalf("info metadata mismatch: got %+v", meta)
	}
}

func TestReconnectReplayAndShutdownSentinel(t *testing.T) {
	srv, dir, done := startTestServer(t)

	rc, err := ipc.NewReplyChannelInDir(dir)
	if err != nil {
		t.Fatalf("NewReplyChannel: %v", err)
	}
	defer rc.Close()

	// Create topic and publish 3 messages BEFORE any consumer connects
	_, _ = rc.Call(srv.IPCPath(), ipc.Request{Op: ipc.OpCreate, Topic: "logs"}, 2*time.Second)
	for i := 0; i < 3; i++ {
		_, err := rc.Call(srv.IPCPath(), ipc.Request{
			Op:    ipc.OpProduce,
			Topic: "logs",
			Key:   []byte("app"),
			Value: []byte{byte('0' + i)},
		}, 2*time.Second)
		if err != nil {
			t.Fatalf("produce %d: %v", i, err)
		}
	}

	// Subscribe from offset 1 -> should replay offsets 1 and 2
	subResp, err := rc.Call(srv.IPCPath(), ipc.Request{
		Op:        ipc.OpSubscribe,
		Topic:     "logs",
		ClientID:  "reader1",
		HasOffset: true,
		Offset:    1,
	}, 2*time.Second)
	if err != nil || subResp.ExitCode != config.ExitSuccess {
		t.Fatalf("subscribe: resp=%+v err=%v", subResp, err)
	}

	cFIFO, err := ipc.OpenConsumerFIFORead(subResp.ConsumerIPC)
	if err != nil {
		t.Fatalf("OpenConsumerFIFORead: %v", err)
	}

	p1, err := ipc.ReadConsumerPacket(cFIFO)
	if err != nil || p1.Offset != 1 {
		t.Fatalf("replay p1: got %+v err=%v", p1, err)
	}
	p2, err := ipc.ReadConsumerPacket(cFIFO)
	if err != nil || p2.Offset != 2 {
		t.Fatalf("replay p2: got %+v err=%v", p2, err)
	}
	// Commit only offset 1 (next = 2), then disconnect
	_ = ipc.SendRequest(srv.IPCPath(), ipc.Request{Op: ipc.OpAck, ClientID: "reader1", Topic: "logs", Offset: 2})
	_, _ = rc.Call(srv.IPCPath(), ipc.Request{Op: ipc.OpDisconnect, ClientID: "reader1", Topic: "logs"}, 2*time.Second)
	cFIFO.Close()

	// Reconnect WITHOUT --offset -> must resume from saved offset 2!
	subResp2, err := rc.Call(srv.IPCPath(), ipc.Request{
		Op:       ipc.OpSubscribe,
		Topic:    "logs",
		ClientID: "reader1",
	}, 2*time.Second)
	if err != nil || subResp2.ExitCode != config.ExitSuccess {
		t.Fatalf("reconnect: resp=%+v err=%v", subResp2, err)
	}

	cFIFO2, err := ipc.OpenConsumerFIFORead(subResp2.ConsumerIPC)
	if err != nil {
		t.Fatalf("OpenConsumerFIFORead(2): %v", err)
	}
	defer cFIFO2.Close()

	resumed, err := ipc.ReadConsumerPacket(cFIFO2)
	if err != nil || resumed.Offset != 2 {
		t.Fatalf("resumed packet: want offset 2, got %+v err=%v", resumed, err)
	}
	_ = ipc.SendRequest(srv.IPCPath(), ipc.Request{Op: ipc.OpAck, ClientID: "reader1", Topic: "logs", Offset: 3})

	// Trigger graceful shutdown -> consumer MUST receive OpShutdown sentinel and Main FIFO must be removed!
	shutdownDone := make(chan struct{})
	go func() {
		srv.ShutdownWithTimeout(500 * time.Millisecond)
		close(shutdownDone)
	}()

	sentinel, err := ipc.ReadConsumerPacket(cFIFO2)
	if err != nil || sentinel.Op != ipc.OpShutdown {
		t.Fatalf("expected OpShutdown sentinel, got %+v err=%v", sentinel, err)
	}

	<-done
	<-shutdownDone

	if ipc.IsFIFO(srv.IPCPath()) {
		t.Errorf("Main FIFO was not cleaned up on shutdown")
	}
	if ipc.IsFIFO(subResp2.ConsumerIPC) {
		t.Errorf("Consumer FIFO was not cleaned up on shutdown")
	}
}
