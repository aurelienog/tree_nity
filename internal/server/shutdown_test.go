package server

import (
	"testing"
	"time"

	"tree_nity/internal/config"
	"tree_nity/internal/ipc"
)

// TestShutdownWaitsForPendingAck verifies the server waits for an in-flight ACK
// and exits early as soon as the consumer commits (without sleeping the full timeout).
func TestShutdownWaitsForPendingAck(t *testing.T) {
	srv, dir, done := startTestServer(t)

	rc, err := ipc.NewReplyChannelInDir(dir)
	if err != nil {
		t.Fatalf("NewReplyChannel: %v", err)
	}
	defer rc.Close()

	_, _ = rc.Call(srv.IPCPath(), ipc.Request{Op: ipc.OpCreate, Topic: "payments"}, 2*time.Second)
	subResp, err := rc.Call(srv.IPCPath(), ipc.Request{
		Op:       ipc.OpSubscribe,
		Topic:    "payments",
		ClientID: "c1",
	}, 2*time.Second)
	if err != nil || subResp.ExitCode != config.ExitSuccess {
		t.Fatalf("subscribe: resp=%+v err=%v", subResp, err)
	}

	cFIFO, err := ipc.OpenConsumerFIFORead(subResp.ConsumerIPC)
	if err != nil {
		t.Fatalf("OpenConsumerFIFORead: %v", err)
	}
	defer cFIFO.Close()

	_, err = rc.Call(srv.IPCPath(), ipc.Request{
		Op:    ipc.OpProduce,
		Topic: "payments",
		Key:   []byte("pay.ok"),
		Value: []byte("100"),
	}, 2*time.Second)
	if err != nil {
		t.Fatalf("produce: %v", err)
	}

	// Consumer receives message 0, but delays sending ACK by 80ms.
	pkt, err := ipc.ReadConsumerPacket(cFIFO)
	if err != nil || pkt.Offset != 0 {
		t.Fatalf("ReadConsumerPacket: pkt=%+v err=%v", pkt, err)
	}

	start := time.Now()
	shutdownDone := make(chan struct{})
	go func() {
		srv.ShutdownWithTimeout(2 * time.Second)
		close(shutdownDone)
	}()

	time.Sleep(80 * time.Millisecond)
	if err := ipc.SendRequest(srv.IPCPath(), ipc.Request{
		Op:       ipc.OpAck,
		ClientID: "c1",
		Topic:    "payments",
		Offset:   1,
	}); err != nil {
		t.Fatalf("delayed ACK failed: %v", err)
	}

	sentinel, err := ipc.ReadConsumerPacket(cFIFO)
	if err != nil || sentinel.Op != ipc.OpShutdown {
		t.Fatalf("expected OpShutdown sentinel, got %+v err=%v", sentinel, err)
	}

	<-done
	<-shutdownDone
	elapsed := time.Since(start)

	if elapsed >= 1500*time.Millisecond {
		t.Errorf("shutdown took %v, expected early completion after ACK", elapsed)
	}

	c, err := srv.consumers.Get("c1")
	if err != nil || c.GetOffset() != 1 {
		t.Errorf("expected committed offset 1 after graceful shutdown, got c=%v err=%v", c, err)
	}
}

// TestShutdownTimeoutWithoutAck verifies the server exits cleanly after the timeout
// even if a consumer never sends an ACK, and still cleans up all FIFOs.
func TestShutdownTimeoutWithoutAck(t *testing.T) {
	srv, dir, done := startTestServer(t)

	rc, err := ipc.NewReplyChannelInDir(dir)
	if err != nil {
		t.Fatalf("NewReplyChannel: %v", err)
	}
	defer rc.Close()

	_, _ = rc.Call(srv.IPCPath(), ipc.Request{Op: ipc.OpCreate, Topic: "slow"}, 2*time.Second)
	subResp, err := rc.Call(srv.IPCPath(), ipc.Request{
		Op:       ipc.OpSubscribe,
		Topic:    "slow",
		ClientID: "stuck_client",
	}, 2*time.Second)
	if err != nil || subResp.ExitCode != config.ExitSuccess {
		t.Fatalf("subscribe: resp=%+v err=%v", subResp, err)
	}

	cFIFO, err := ipc.OpenConsumerFIFORead(subResp.ConsumerIPC)
	if err != nil {
		t.Fatalf("OpenConsumerFIFORead: %v", err)
	}
	defer cFIFO.Close()

	_, _ = rc.Call(srv.IPCPath(), ipc.Request{
		Op:    ipc.OpProduce,
		Topic: "slow",
		Key:   []byte("k"),
		Value: []byte("v"),
	}, 2*time.Second)

	// Read message but intentionally DO NOT send ACK.
	if _, err := ipc.ReadConsumerPacket(cFIFO); err != nil {
		t.Fatalf("ReadConsumerPacket: %v", err)
	}

	start := time.Now()
	shutdownDone := make(chan struct{})
	go func() {
		srv.ShutdownWithTimeout(150 * time.Millisecond)
		close(shutdownDone)
	}()

	sentinel, err := ipc.ReadConsumerPacket(cFIFO)
	if err != nil || sentinel.Op != ipc.OpShutdown {
		t.Fatalf("expected OpShutdown sentinel after timeout, got %+v err=%v", sentinel, err)
	}

	<-done
	<-shutdownDone
	elapsed := time.Since(start)

	if elapsed < 140*time.Millisecond {
		t.Errorf("shutdown exited too early (%v), should wait for timeout", elapsed)
	}
	if ipc.IsFIFO(srv.IPCPath()) || ipc.IsFIFO(subResp.ConsumerIPC) {
		t.Errorf("FIFOs were not cleaned up after timeout shutdown")
	}
}

// TestCrossTopicPrefixIsolation ensures matching prefixes on one topic never leak to another topic.
func TestCrossTopicPrefixIsolation(t *testing.T) {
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

	_, _ = rc.Call(srv.IPCPath(), ipc.Request{Op: ipc.OpCreate, Topic: "topic_a"}, 2*time.Second)
	_, _ = rc.Call(srv.IPCPath(), ipc.Request{Op: ipc.OpCreate, Topic: "topic_b"}, 2*time.Second)

	subA, err := rc.Call(srv.IPCPath(), ipc.Request{
		Op: ipc.OpSubscribe, Topic: "topic_a", ClientID: "cA", Prefix: "user",
	}, 2*time.Second)
	if err != nil || subA.ExitCode != config.ExitSuccess {
		t.Fatalf("subscribe A: %+v %v", subA, err)
	}
	subB, err := rc.Call(srv.IPCPath(), ipc.Request{
		Op: ipc.OpSubscribe, Topic: "topic_b", ClientID: "cB", Prefix: "user",
	}, 2*time.Second)
	if err != nil || subB.ExitCode != config.ExitSuccess {
		t.Fatalf("subscribe B: %+v %v", subB, err)
	}

	fifoA, _ := ipc.OpenConsumerFIFORead(subA.ConsumerIPC)
	defer fifoA.Close()
	fifoB, _ := ipc.OpenConsumerFIFORead(subB.ConsumerIPC)
	defer fifoB.Close()

	// Publish to topic_a only
	_, _ = rc.Call(srv.IPCPath(), ipc.Request{
		Op: ipc.OpProduce, Topic: "topic_a", Key: []byte("user.login"), Value: []byte("fromA"),
	}, 2*time.Second)

	// Publish a sentinel message to topic_b to prove topic_a's message was NOT delivered to cB
	_, _ = rc.Call(srv.IPCPath(), ipc.Request{
		Op: ipc.OpProduce, Topic: "topic_b", Key: []byte("user.logout"), Value: []byte("fromB"),
	}, 2*time.Second)

	pktA, err := ipc.ReadConsumerPacket(fifoA)
	if err != nil || string(pktA.Value) != "fromA" {
		t.Fatalf("cA got %+v err=%v, want fromA", pktA, err)
	}
	pktB, err := ipc.ReadConsumerPacket(fifoB)
	if err != nil || string(pktB.Value) != "fromB" {
		t.Fatalf("cB got %+v err=%v, want fromB (topic isolation broken!)", pktB, err)
	}
}
