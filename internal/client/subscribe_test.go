package client

import (
	"context"
	"encoding/json"
	"os"
	"testing"
	"time"

	"tree_nity/internal/consumer"
	"tree_nity/internal/ipc"
)

func TestSubscribeReceivesMessageAndAcks(t *testing.T) {
	client, srv := startTestServer(t)

	// 1. Crear topic.
	_, err := client.Execute(context.Background(), &Command{
		Name:  "create",
		Topic: "events",
	})
	if err != nil {
		t.Fatalf("failed to create topic: %v", err)
	}

	// 2. Crear un mensaje directamente mediante IPC.
	_, err = client.sendRequest(ipc.Request{
		Op:    ipc.OpProduce,
		Topic: "events",
		Key:   []byte("user.created"),
		Value: []byte("Alice"),
	})
	if err != nil {
		t.Fatalf("failed to produce message: %v", err)
	}

	// 3. Suscribirse en una goroutine.
	subscribeDone := make(chan error, 1)

	go func() {
		_, err := client.Execute(context.Background(), &Command{
			Name:     "subscribe",
			Topic:    "events",
			ClientID: "consumer1",
		})
		subscribeDone <- err
	}()

	// 4. Esperar a que el ACK actualice el offset.
	deadline := time.Now().Add(2 * time.Second)

	for time.Now().Before(deadline) {
		result, err := client.getConsumerInfo("consumer1")
		if err == nil {
			var metadata consumer.Metadata

			if err := json.Unmarshal([]byte(result), &metadata); err != nil {
				t.Fatalf("failed to decode consumer metadata: %v", err)
			}

			if metadata.Offset == 1 {
				break
			}
		}

		time.Sleep(10 * time.Millisecond)
	}

	// 5. Comprobar el offset definitivo.
	result, err := client.getConsumerInfo("consumer1")
	if err != nil {
		t.Fatalf("failed to get consumer info: %v", err)
	}

	var metadata consumer.Metadata
	if err := json.Unmarshal([]byte(result), &metadata); err != nil {
		t.Fatalf("failed to decode metadata: %v", err)
	}

	if metadata.Offset != 1 {
		t.Fatalf("expected offset 1, got %d", metadata.Offset)
	}

	// 6. Apagar servidor y esperar a que termine el consumer.
	srv.ShutdownWithTimeout(100 * time.Millisecond)

	select {
	case err := <-subscribeDone:
		if err != nil {
			t.Fatalf("subscribe returned error: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("consumer did not stop in time")
	}
}

func createTestTopic(t *testing.T, client *Client, topic string) {
	t.Helper()

	_, err := client.Execute(context.Background(), &Command{
		Name:  "create",
		Topic: topic,
	})
	if err != nil {
		t.Fatalf("failed to create topic: %v", err)
	}
}

func produceTestMessage(t *testing.T, client *Client, topic, key, value string) {
	t.Helper()

	_, err := client.sendRequest(ipc.Request{
		Op:    ipc.OpProduce,
		Topic: topic,
		Key:   []byte(key),
		Value: []byte(value),
	})
	if err != nil {
		t.Fatalf("failed to produce message: %v", err)
	}
}

func waitForOffset(t *testing.T, client *Client, clientID string, expected uint32) {
	t.Helper()

	deadline := time.Now().Add(2 * time.Second)

	for time.Now().Before(deadline) {
		result, err := client.getConsumerInfo(clientID)
		if err == nil {
			var metadata consumer.Metadata

			if err := json.Unmarshal([]byte(result), &metadata); err != nil {
				t.Fatalf("failed to decode metadata: %v", err)
			}

			if metadata.Offset == expected {
				return
			}
		}

		time.Sleep(10 * time.Millisecond)
	}

	t.Fatalf("consumer %s did not reach offset %d", clientID, expected)
}

func TestSubscribeWithMatchingPrefix(t *testing.T) {
	client, srv := startTestServer(t)

	createTestTopic(t, client, "events")
	produceTestMessage(t, client, "events", "user.created", "Alice")

	done := make(chan error, 1)

	go func() {
		_, err := client.Execute(context.Background(), &Command{
			Name:     "subscribe",
			Topic:    "events",
			ClientID: "consumer1",
			Prefix:   "user",
		})
		done <- err
	}()

	waitForOffset(t, client, "consumer1", 1)

	srv.ShutdownWithTimeout(100 * time.Millisecond)

	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("subscribe failed: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("consumer did not stop")
	}
}

func TestSubscribeWithNonMatchingPrefix(t *testing.T) {
	client, srv := startTestServer(t)

	createTestTopic(t, client, "events")
	produceTestMessage(t, client, "events", "order.created", "Order1")

	done := make(chan error, 1)

	go func() {
		_, err := client.Execute(context.Background(), &Command{
			Name:     "subscribe",
			Topic:    "events",
			ClientID: "consumer1",
			Prefix:   "user",
		})
		done <- err
	}()

	// Esperamos a que el consumer se registre.
	waitForConsumerRegistration(t, client, "consumer1")

	time.Sleep(100 * time.Millisecond)

	result, err := client.getConsumerInfo("consumer1")
	if err != nil {
		t.Fatalf("failed to get consumer info: %v", err)
	}

	var metadata consumer.Metadata
	if err := json.Unmarshal([]byte(result), &metadata); err != nil {
		t.Fatalf("failed to decode metadata: %v", err)
	}

	if metadata.Offset != 0 {
		t.Fatalf("expected offset 0, got %d", metadata.Offset)
	}

	srv.ShutdownWithTimeout(100 * time.Millisecond)

	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("subscribe failed: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("consumer did not stop")
	}
}

func waitForConsumerRegistration(t *testing.T, client *Client, clientID string) {
	t.Helper()

	deadline := time.Now().Add(2 * time.Second)

	for time.Now().Before(deadline) {
		_, err := client.getConsumerInfo(clientID)
		if err == nil {
			return
		}

		time.Sleep(10 * time.Millisecond)
	}

	t.Fatalf("consumer %s was not registered", clientID)
}

func TestSubscribeWithEmptyPrefix(t *testing.T) {
	client, srv := startTestServer(t)

	createTestTopic(t, client, "events")

	produceTestMessage(t, client, "events", "user.created", "Alice")
	produceTestMessage(t, client, "events", "order.created", "Order1")
	produceTestMessage(t, client, "events", "payment.completed", "Payment1")

	done := make(chan error, 1)

	go func() {
		_, err := client.Execute(context.Background(), &Command{
			Name:     "subscribe",
			Topic:    "events",
			ClientID: "consumer1",
			Prefix:   "",
		})
		done <- err
	}()

	waitForOffset(t, client, "consumer1", 3)

	srv.ShutdownWithTimeout(100 * time.Millisecond)

	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("subscribe failed: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("consumer did not stop")
	}
}

func TestSubscribeWithMixedPrefixes(t *testing.T) {
	client, srv := startTestServer(t)

	createTestTopic(t, client, "events")

	produceTestMessage(t, client, "events", "user.created", "Alice")
	produceTestMessage(t, client, "events", "order.created", "Order1")
	produceTestMessage(t, client, "events", "user.updated", "Bob")
	produceTestMessage(t, client, "events", "payment.completed", "Payment1")
	produceTestMessage(t, client, "events", "user.deleted", "Charlie")

	done := make(chan error, 1)

	go func() {
		_, err := client.Execute(context.Background(), &Command{
			Name:     "subscribe",
			Topic:    "events",
			ClientID: "consumer1",
			Prefix:   "user",
		})
		done <- err
	}()

	// Los mensajes coincidentes tienen offsets 0, 2 y 4.
	// El siguiente offset almacenado debe ser 5.
	waitForOffset(t, client, "consumer1", 5)

	srv.ShutdownWithTimeout(100 * time.Millisecond)

	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("subscribe failed: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("consumer did not stop")
	}
}

func TestSubscribeResumeFromStoredOffset(t *testing.T) {
	client, srv := startTestServer(t)

	createTestTopic(t, client, "events")

	produceTestMessage(t, client, "events", "user.created", "Alice")
	produceTestMessage(t, client, "events", "user.updated", "Bob")
	produceTestMessage(t, client, "events", "user.deleted", "Charlie")

	// Primera suscripción.
	firstDone := make(chan error, 1)

	go func() {
		_, err := client.Execute(context.Background(), &Command{
			Name:     "subscribe",
			Topic:    "events",
			ClientID: "consumer1",
			Prefix:   "user",
		})
		firstDone <- err
	}()

	// Esperar a que confirme los tres mensajes.
	waitForOffset(t, client, "consumer1", 3)

	// Desconectar el consumer sin apagar el servidor.
	_, err := client.sendRequest(ipc.Request{
		Op:       ipc.OpDisconnect,
		ClientID: "consumer1",
	})
	if err != nil {
		t.Fatalf("failed to disconnect consumer: %v", err)
	}

	// Esperar a que termine la primera suscripción.
	select {
	case err := <-firstDone:
		if err != ErrServerDisconnected {
			t.Fatalf("expected server disconnected, got: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("first consumer did not disconnect")
	}

	// Segunda suscripción con el mismo ClientID.
	secondDone := make(chan error, 1)

	go func() {
		_, err := client.Execute(context.Background(), &Command{
			Name:     "subscribe",
			Topic:    "events",
			ClientID: "consumer1",
			Prefix:   "user",
		})
		secondDone <- err
	}()

	// No debe volver a consumir los mensajes anteriores.
	waitForConsumerRegistration(t, client, "consumer1")

	time.Sleep(100 * time.Millisecond)

	result, err := client.getConsumerInfo("consumer1")
	if err != nil {
		t.Fatalf("failed to get consumer info: %v", err)
	}

	var metadata consumer.Metadata
	if err := json.Unmarshal([]byte(result), &metadata); err != nil {
		t.Fatalf("failed to decode metadata: %v", err)
	}

	if metadata.Offset != 3 {
		t.Fatalf("expected resumed offset 3, got %d", metadata.Offset)
	}

	// Apagar servidor y terminar la segunda suscripción.
	srv.ShutdownWithTimeout(100 * time.Millisecond)

	select {
	case err := <-secondDone:
		if err != nil {
			t.Fatalf("second subscription failed: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("second consumer did not stop")
	}
}

func TestSubscribeResumeFromCustomOffset(t *testing.T) {
	client, srv := startTestServer(t)

	createTestTopic(t, client, "events")

	produceTestMessage(t, client, "events", "user.created", "Alice")
	produceTestMessage(t, client, "events", "user.updated", "Bob")
	produceTestMessage(t, client, "events", "user.deleted", "Charlie")

	// Primera suscripción.
	firstDone := make(chan error, 1)

	go func() {
		_, err := client.Execute(context.Background(), &Command{
			Name:     "subscribe",
			Topic:    "events",
			ClientID: "consumer1",
			Prefix:   "user",
		})
		firstDone <- err
	}()

	waitForOffset(t, client, "consumer1", 3)

	// Desconectar.
	_, err := client.sendRequest(ipc.Request{
		Op:       ipc.OpDisconnect,
		ClientID: "consumer1",
	})
	if err != nil {
		t.Fatalf("failed to disconnect consumer: %v", err)
	}

	select {
	case err := <-firstDone:
		if err != ErrServerDisconnected {
			t.Fatalf("expected server disconnected, got: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("first consumer did not disconnect")
	}

	// Solicitar un offset personalizado: 1.
	customOffset := uint32(1)

	secondDone := make(chan error, 1)

	go func() {
		_, err := client.Execute(context.Background(), &Command{
			Name:     "subscribe",
			Topic:    "events",
			ClientID: "consumer1",
			Prefix:   "user",
			Offset:   &customOffset,
		})
		secondDone <- err
	}()

	// El mensaje de offset 1 debe recibirse y confirmarse.
	// Después se espera el offset 3.
	waitForOffset(t, client, "consumer1", 3)

	srv.ShutdownWithTimeout(100 * time.Millisecond)

	select {
	case err := <-secondDone:
		if err != nil {
			t.Fatalf("second subscription failed: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("second consumer did not stop")
	}
}

func TestSubscribeGracefulDisconnect(t *testing.T) {
	client, srv := startTestServer(t)

	// 1. Create a topic.
	createTestTopic(t, client, "events")

	// 2. Start the first subscription with a cancellable context.
	ctx, cancel := context.WithCancel(context.Background())

	firstDone := make(chan error, 1)

	go func() {
		_, err := client.Execute(ctx, &Command{
			Name:     "subscribe",
			Topic:    "events",
			ClientID: "consumer_shutdown",
		})
		firstDone <- err
	}()

	// 3. Wait until the consumer is registered.
	waitForConsumerRegistration(t, client, "consumer_shutdown")

	// 4. Cancel the subscription.
	cancel()

	// 5. The first subscription should finish successfully.
	select {
	case err := <-firstDone:
		if err != nil {
			t.Fatalf("expected graceful disconnect, got: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("subscription did not stop after cancellation")
	}

	// 6. Subscribe again using the same ClientID.
	// This should work if the previous session was disconnected.
	secondDone := make(chan error, 1)

	go func() {
		_, err := client.Execute(context.Background(), &Command{
			Name:     "subscribe",
			Topic:    "events",
			ClientID: "consumer_shutdown",
		})
		secondDone <- err
	}()

	// 7. Produce a message to verify the new subscription is active.
	produceTestMessage(t, client, "events", "user.created", "Alice")

	// The second subscription must receive and acknowledge the message.
	waitForOffset(t, client, "consumer_shutdown", 1)

	// 8. Shut down the server and wait for the second subscription.
	srv.ShutdownWithTimeout(100 * time.Millisecond)

	select {
	case err := <-secondDone:
		if err != nil {
			t.Fatalf("second subscription failed: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("second subscription did not stop")
	}
}

func waitForConsumerDisconnected(t *testing.T, c *consumer.Consumer) {
	t.Helper()

	deadline := time.Now().Add(2 * time.Second)

	for time.Now().Before(deadline) {
		if !c.IsConnected() {
			return
		}

		time.Sleep(10 * time.Millisecond)
	}

	t.Fatal("consumer was not disconnected")
}

func TestSubscribeDisconnectsWhenInitialOutputFails(t *testing.T) {
	client, srv := startTestServer(t)

	createTestTopic(t, client, "events")

	oldStdout := os.Stdout
	reader, writer, err := os.Pipe()
	if err != nil {
		t.Fatalf("failed to create pipe: %v", err)
	}

	os.Stdout = reader

	command := &Command{
		Name:     "subscribe",
		Topic:    "events",
		ClientID: "consumer_output_error",
	}

	err = client.subscribe(context.Background(), command)

	os.Stdout = oldStdout
	reader.Close()
	writer.Close()

	if err == nil {
		t.Fatal("expected stdout write error")
	}

	// Comprobar que el mismo ClientID puede suscribirse otra vez.
	// Si la sesión anterior quedó activa, el servidor debería rechazarlo.
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	done := make(chan error, 1)

	go func() {
		done <- client.subscribe(ctx, command)
	}()

	produceTestMessage(t, client, "events", "user.created", "Alice")
	waitForOffset(t, client, "consumer_output_error", 1)

	cancel()

	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("second subscription failed: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("second subscription did not stop")
	}

	srv.ShutdownWithTimeout(100 * time.Millisecond)
}

func TestSubscribeDisconnectsWhenMessageOutputFails(t *testing.T) {
	client, srv := startTestServer(t)

	createTestTopic(t, client, "events")

	oldStdout := os.Stdout
	reader, writer, err := os.Pipe()
	if err != nil {
		t.Fatalf("failed to create pipe: %v", err)
	}

	// Set os.Stdout BEFORE starting the goroutine (no data race on global os.Stdout).
	os.Stdout = writer

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	done := make(chan error, 1)
	go func() {
		done <- client.subscribe(ctx, &Command{
			Name:     "subscribe",
			Topic:    "events",
			ClientID: "consumer_message_error",
		})
	}()

	// Wait for consumer registration (and "subscribed to events" written to pipe).
	waitForConsumerRegistration(t, client, "consumer_message_error")

	// Close read end of pipe so the next write to os.Stdout fails with EPIPE.
	reader.Close()

	produceTestMessage(t, client, "events", "user.created", "Alice")

	select {
	case err := <-done:
		if err == nil {
			os.Stdout = oldStdout
			writer.Close()
			t.Fatal("expected stdout write error")
		}
	case <-time.After(2 * time.Second):
		cancel()
		<-done
		os.Stdout = oldStdout
		writer.Close()
		t.Fatal("subscription did not stop after stdout failure")
	}

	// Restore os.Stdout ONLY AFTER the goroutine has completely exited.
	os.Stdout = oldStdout
	writer.Close()

	// Verify the same ClientID can subscribe again (previous session was cleanly disconnected).
	ctx2, cancel2 := context.WithCancel(context.Background())
	secondDone := make(chan error, 1)
	go func() {
		secondDone <- client.subscribe(ctx2, &Command{
			Name:     "subscribe",
			Topic:    "events",
			ClientID: "consumer_message_error",
		})
	}()

	waitForConsumerRegistration(t, client, "consumer_message_error")
	cancel2()

	select {
	case err := <-secondDone:
		if err != nil {
			t.Fatalf("second subscription failed: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("second subscription did not stop")
	}

	srv.ShutdownWithTimeout(100 * time.Millisecond)
}
