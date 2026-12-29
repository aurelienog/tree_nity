package tests

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"tree_nity/internal/consumer"
	"tree_nity/internal/ipc"
	"tree_nity/internal/message"
)

type binaries struct {
	server string
	client string
}

type serverProc struct {
	cmd     *exec.Cmd
	ipcPath string
	done    chan struct{}
	waitErr error
}

func buildBinaries(t *testing.T) binaries {
	t.Helper()
	binDir := t.TempDir()
	srvBin := filepath.Join(binDir, "server")
	cliBin := filepath.Join(binDir, "client")

	for _, target := range []struct {
		out string
		pkg string
	}{
		{srvBin, "./cmd/server"},
		{cliBin, "./cmd/client"},
	} {
		cmd := exec.Command("go", "build", "-o", target.out, target.pkg)
		cmd.Dir = ".."
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("go build %s failed: %v\n%s", target.pkg, err, string(out))
		}
	}
	return binaries{server: srvBin, client: cliBin}
}

func startServerProcess(t *testing.T, serverBin string) *serverProc {
	t.Helper()
	cmd := exec.Command(serverBin)
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatalf("server StdoutPipe: %v", err)
	}
	var stderr bytes.Buffer
	cmd.Stderr = &stderr

	if err := cmd.Start(); err != nil {
		t.Fatalf("start server: %v", err)
	}

	lineCh := make(chan string, 1)
	go func() {
		scanner := bufio.NewScanner(stdout)
		if scanner.Scan() {
			lineCh <- strings.TrimSpace(scanner.Text())
		}
	}()

	var ipcPath string
	select {
	case ipcPath = <-lineCh:
	case <-time.After(3 * time.Second):
		_ = cmd.Process.Kill()
		t.Fatalf("server did not print IPC path in time (stderr: %s)", stderr.String())
	}

	sp := &serverProc{
		cmd:     cmd,
		ipcPath: ipcPath,
		done:    make(chan struct{}),
	}
	go func() {
		sp.waitErr = cmd.Wait()
		close(sp.done)
	}()

	t.Cleanup(func() {
		select {
		case <-sp.done:
			return
		default:
			_ = cmd.Process.Signal(syscall.SIGTERM)
			select {
			case <-sp.done:
			case <-time.After(3 * time.Second):
				_ = cmd.Process.Kill()
				<-sp.done
			}
		}
	})

	return sp
}

func runClient(t *testing.T, clientBin string, stdin []byte, args ...string) (string, string, int) {
	t.Helper()
	cmd := exec.Command(clientBin, args...)
	if stdin != nil {
		cmd.Stdin = bytes.NewReader(stdin)
	}
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr

	err := cmd.Run()
	exitCode := 0
	if err != nil {
		var exitErr *exec.ExitError
		if errors.As(err, &exitErr) {
			exitCode = exitErr.ExitCode()
		} else {
			t.Fatalf("exec client %v failed: %v", args, err)
		}
	}
	return stdout.String(), stderr.String(), exitCode
}

func TestE2EOfficialScenarioAndGracefulShutdown(t *testing.T) {
	bins := buildBinaries(t)
	srv := startServerProcess(t, bins.server)
	ipcPath := srv.ipcPath

	// 1. Create topics and list
	out, _, code := runClient(t, bins.client, nil, ipcPath, "create", "user_events")
	if code != 0 || strings.TrimSpace(out) != "topic created" {
		t.Fatalf("create user_events: code=%d out=%q", code, out)
	}
	out, _, code = runClient(t, bins.client, nil, ipcPath, "create", "orders")
	if code != 0 || strings.TrimSpace(out) != "topic created" {
		t.Fatalf("create orders: code=%d out=%q", code, out)
	}
	out, _, code = runClient(t, bins.client, nil, ipcPath, "list")
	if code != 0 || strings.TrimSpace(out) != "user_events,orders" {
		t.Fatalf("list: code=%d out=%q", code, out)
	}

	// 2. Start subscribed consumer in background
	subCmd := exec.Command(bins.client, ipcPath, "subscribe", "user_events", "client0", "--prefix", "user.create")
	subStdout, err := subCmd.StdoutPipe()
	if err != nil {
		t.Fatalf("sub StdoutPipe: %v", err)
	}
	if err := subCmd.Start(); err != nil {
		t.Fatalf("start subscribe: %v", err)
	}

	reader := bufio.NewReader(subStdout)
	confirm, err := reader.ReadString('\n')
	if err != nil || strings.TrimSpace(confirm) != "subscribed to user_events" {
		_ = subCmd.Process.Kill()
		t.Fatalf("subscribe confirm = %q, err = %v", confirm, err)
	}

	// 3. Produce the 4 messages from Figure VIII.1
	input := strings.Join([]string{
		`user.create:{"user":"reach","age":25}`,
		`user.update:{"user":"norminet","age":42}`,
		`user.delete:{"user":"froz","age":24}`,
		`user.create:{"user":"moulinette","age":1337}`,
	}, "\n") + "\n"

	_, stderr, code := runClient(t, bins.client, []byte(input), ipcPath, "produce", "user_events")
	if code != 0 {
		t.Fatalf("produce failed: code=%d stderr=%q", code, stderr)
	}

	line1, err := reader.ReadString('\n')
	if err != nil || strings.TrimSpace(line1) != `user.create:{"user":"reach","age":25}` {
		t.Fatalf("line1 = %q, err = %v", line1, err)
	}
	line2, err := reader.ReadString('\n')
	if err != nil || strings.TrimSpace(line2) != `user.create:{"user":"moulinette","age":1337}` {
		t.Fatalf("line2 = %q, err = %v", line2, err)
	}

	// 4. Verify info client0 reaches offset 4
	var meta consumer.Metadata
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		out, _, code = runClient(t, bins.client, nil, ipcPath, "info", "client0")
		if code == 0 && json.Unmarshal([]byte(strings.TrimSpace(out)), &meta) == nil && meta.Offset == 4 {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	if meta.ClientID != "client0" || meta.Topic != "user_events" || meta.Offset != 4 || meta.Prefix != "user.create" {
		t.Fatalf("info mismatch: got %+v", meta)
	}

	// 5. Send SIGTERM to server -> BOTH server and subscribed consumer MUST exit cleanly with code 0
	if err := srv.cmd.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatalf("SIGTERM server: %v", err)
	}

	subDone := make(chan error, 1)
	go func() {
		subDone <- subCmd.Wait()
	}()

	select {
	case err := <-subDone:
		if err != nil {
			t.Fatalf("subscribed consumer did not exit with code 0 on server shutdown: %v", err)
		}
	case <-time.After(3 * time.Second):
		_ = subCmd.Process.Kill()
		t.Fatal("subscribed consumer hung on server shutdown")
	}

	select {
	case <-srv.done:
		if srv.waitErr != nil {
			t.Fatalf("server did not exit with code 0 on SIGTERM: %v", srv.waitErr)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("server did not exit in time")
	}

	// 6. Verify all IPC FIFOs were removed
	if ipc.IsFIFO(ipcPath) {
		t.Errorf("Main FIFO %s still exists after server shutdown", ipcPath)
	}
	if ipc.IsFIFO(meta.IPCPath) {
		t.Errorf("Consumer FIFO %s still exists after server shutdown", meta.IPCPath)
	}
}

func TestE2ERawBinaryAndTruncatedInput(t *testing.T) {
	bins := buildBinaries(t)
	srv := startServerProcess(t, bins.server)
	ipcPath := srv.ipcPath

	_, _, code := runClient(t, bins.client, nil, ipcPath, "create", "bin_topic")
	if code != 0 {
		t.Fatalf("create bin_topic failed with code %d", code)
	}

	// Start --raw consumer
	subCmd := exec.Command(bins.client, ipcPath, "subscribe", "bin_topic", "raw_reader", "--raw")
	subStdout, err := subCmd.StdoutPipe()
	if err != nil {
		t.Fatalf("StdoutPipe: %v", err)
	}
	if err := subCmd.Start(); err != nil {
		t.Fatalf("start raw subscribe: %v", err)
	}
	defer func() {
		_ = subCmd.Process.Signal(syscall.SIGINT)
		_ = subCmd.Wait()
	}()

	reader := bufio.NewReader(subStdout)
	confirm, err := reader.ReadString('\n')
	if err != nil || strings.TrimSpace(confirm) != "subscribed to bin_topic" {
		t.Fatalf("raw subscribe confirm = %q, err = %v", confirm, err)
	}

	// Produce 2 back-to-back binary records containing null bytes and 0xFF
	want := []message.Message{
		{Offset: 0, Key: []byte{0x00, 0xFF, 0x01}, Value: []byte{0xDE, 0xAD, 0x00, 0xBE, 0xEF}},
		{Offset: 1, Key: []byte("fish.shark"), Value: []byte{0x01, 0x02, 0x03}},
	}
	var rawInput bytes.Buffer
	for _, m := range want {
		if err := message.WriteRawProducerRecord(&rawInput, m); err != nil {
			t.Fatalf("WriteRawProducerRecord: %v", err)
		}
	}

	_, stderr, code := runClient(t, bins.client, rawInput.Bytes(), ipcPath, "produce", "bin_topic", "--raw")
	if code != 0 {
		t.Fatalf("produce --raw failed: code=%d stderr=%q", code, stderr)
	}

	for i, w := range want {
		got, err := message.ReadRawConsumerRecord(reader)
		if err != nil {
			t.Fatalf("ReadRawConsumerRecord(%d): %v", i, err)
		}
		if got.Offset != w.Offset || !bytes.Equal(got.Key, w.Key) || !bytes.Equal(got.Value, w.Value) {
			t.Errorf("record %d mismatch: got %+v, want %+v", i, got, w)
		}
	}

	// Truncated binary record at EOF (cut right after key, 0 bytes of valuesize) -> Exit Code 1
	var truncated bytes.Buffer
	_ = message.WriteRawProducerRecord(&truncated, message.Message{Key: []byte("ab"), Value: []byte("cd")})
	cutRightAfterKey := truncated.Bytes()[:6]
	_, _, code = runClient(t, bins.client, cutRightAfterKey, ipcPath, "produce", "bin_topic", "--raw")
	if code != 1 {
		t.Errorf("truncated raw record: got exit code %d, want 1", code)
	}
}

func TestE2EExitCodesAndPrecedence(t *testing.T) {
	bins := buildBinaries(t)
	srv := startServerProcess(t, bins.server)
	ipcPath := srv.ipcPath

	// Invalid IPC path -> 1
	if _, _, code := runClient(t, bins.client, nil, "/tmp/does_not_exist_123456", "list"); code != 1 {
		t.Errorf("invalid IPC: got %d, want 1", code)
	}

	// Orphan FIFO (server disconnected) -> 3
	orphan := filepath.Join(t.TempDir(), "dead.server.fifo")
	if err := ipc.CreateFIFO(orphan); err != nil {
		t.Fatalf("CreateFIFO: %v", err)
	}
	if _, _, code := runClient(t, bins.client, nil, orphan, "list"); code != 3 {
		t.Errorf("dead server FIFO: got %d, want 3", code)
	}

	// Precedence 1 > 3: invalid client name on dead FIFO MUST return 1, not 3
	if _, _, code := runClient(t, bins.client, nil, orphan, "info", "bad@name"); code != 1 {
		t.Errorf("precedence 1 > 3 (invalid client on dead FIFO): got %d, want 1", code)
	}

	// Duplicate topic -> 2
	_, _, _ = runClient(t, bins.client, nil, ipcPath, "create", "dup_topic")
	if _, _, code := runClient(t, bins.client, nil, ipcPath, "create", "dup_topic"); code != 2 {
		t.Errorf("duplicate topic: got %d, want 2", code)
	}

	// Produce to missing topic with EMPTY stdin -> 2
	if _, _, code := runClient(t, bins.client, []byte{}, ipcPath, "produce", "missing_topic"); code != 2 {
		t.Errorf("produce missing topic (empty stdin): got %d, want 2", code)
	}

	// Subscribe to missing topic -> 2
	if _, _, code := runClient(t, bins.client, nil, ipcPath, "subscribe", "missing_topic", "c1"); code != 2 {
		t.Errorf("subscribe missing topic: got %d, want 2", code)
	}

	// Info on unknown client -> 2
	if _, _, code := runClient(t, bins.client, nil, ipcPath, "info", "nobody"); code != 2 {
		t.Errorf("info unknown client: got %d, want 2", code)
	}

	// Duplicate active subscriber -> 2
	subCmd := exec.Command(bins.client, ipcPath, "subscribe", "dup_topic", "active_c")
	subStdout, _ := subCmd.StdoutPipe()
	if err := subCmd.Start(); err != nil {
		t.Fatalf("start active_c: %v", err)
	}
	defer func() {
		_ = subCmd.Process.Signal(syscall.SIGINT)
		_ = subCmd.Wait()
	}()
	_, _ = bufio.NewReader(subStdout).ReadString('\n')

	if _, _, code := runClient(t, bins.client, nil, ipcPath, "subscribe", "dup_topic", "active_c"); code != 2 {
		t.Errorf("duplicate active subscriber: got %d, want 2", code)
	}
}

func TestE2EMultipleIndependentServers(t *testing.T) {
	bins := buildBinaries(t)
	srv1 := startServerProcess(t, bins.server)
	srv2 := startServerProcess(t, bins.server)

	if srv1.ipcPath == srv2.ipcPath {
		t.Fatalf("two servers produced identical IPC path: %s", srv1.ipcPath)
	}

	_, _, code := runClient(t, bins.client, nil, srv1.ipcPath, "create", "alpha")
	if code != 0 {
		t.Fatalf("server1 create alpha: code=%d", code)
	}
	_, _, code = runClient(t, bins.client, nil, srv2.ipcPath, "create", "beta")
	if code != 0 {
		t.Fatalf("server2 create beta: code=%d", code)
	}

	out1, _, _ := runClient(t, bins.client, nil, srv1.ipcPath, "list")
	out2, _, _ := runClient(t, bins.client, nil, srv2.ipcPath, "list")

	if strings.TrimSpace(out1) != "alpha" || strings.TrimSpace(out2) != "beta" {
		t.Errorf("server isolation failed: server1=%q server2=%q", out1, out2)
	}
}

func TestE2EReconnectAndReplay(t *testing.T) {
	bins := buildBinaries(t)
	srv := startServerProcess(t, bins.server)
	ipcPath := srv.ipcPath

	_, _, _ = runClient(t, bins.client, nil, ipcPath, "create", "history")
	_, _, code := runClient(t, bins.client, []byte("k:m0\nk:m1\nk:m2\n"), ipcPath, "produce", "history")
	if code != 0 {
		t.Fatalf("produce history failed: code=%d", code)
	}

	// First subscription consumes all 3 messages, then disconnects via SIGINT
	sub1 := exec.Command(bins.client, ipcPath, "subscribe", "history", "replayer")
	out1, _ := sub1.StdoutPipe()
	if err := sub1.Start(); err != nil {
		t.Fatalf("start sub1: %v", err)
	}
	r1 := bufio.NewReader(out1)
	_, _ = r1.ReadString('\n') // subscribed to history
	for i := 0; i < 3; i++ {
		if _, err := r1.ReadString('\n'); err != nil {
			t.Fatalf("sub1 read %d: %v", i, err)
		}
	}
	time.Sleep(50 * time.Millisecond)
	_ = sub1.Process.Signal(syscall.SIGINT)
	if err := sub1.Wait(); err != nil {
		t.Fatalf("sub1 SIGINT exit error: %v", err)
	}

	// Metadata must still exist after disconnect
	infoOut, _, code := runClient(t, bins.client, nil, ipcPath, "info", "replayer")
	if code != 0 || !strings.Contains(infoOut, `"offset":3`) {
		t.Fatalf("info after disconnect: code=%d out=%q", code, infoOut)
	}

	// Reconnect with --offset 1 -> must replay m1 and m2
	sub2 := exec.Command(bins.client, ipcPath, "subscribe", "history", "replayer", "--offset", "1")
	out2, _ := sub2.StdoutPipe()
	if err := sub2.Start(); err != nil {
		t.Fatalf("start sub2: %v", err)
	}
	defer func() {
		_ = sub2.Process.Signal(syscall.SIGINT)
		_ = sub2.Wait()
	}()
	r2 := bufio.NewReader(out2)
	_, _ = r2.ReadString('\n') // subscribed to history

	l1, err := r2.ReadString('\n')
	if err != nil || strings.TrimSpace(l1) != "k:m1" {
		t.Fatalf("replay line 1 = %q, want k:m1 (err=%v)", l1, err)
	}
	l2, err := r2.ReadString('\n')
	if err != nil || strings.TrimSpace(l2) != "k:m2" {
		t.Fatalf("replay line 2 = %q, want k:m2 (err=%v)", l2, err)
	}
}

func TestE2ELargeReplayNoDeadlock(t *testing.T) {
	bins := buildBinaries(t)
	srv := startServerProcess(t, bins.server)
	ipcPath := srv.ipcPath

	_, _, code := runClient(t, bins.client, nil, ipcPath, "create", "big_topic")
	if code != 0 {
		t.Fatalf("create big_topic failed: code=%d", code)
	}

	// 3000 messages (~240 KiB consumer payload + ~110 KiB ACKs): exceeds Linux 64 KiB pipe buffer on BOTH FIFOs.
	const totalMsgs = 3000
	var input bytes.Buffer
	padding := strings.Repeat("x", 60)
	for i := 0; i < totalMsgs; i++ {
		fmt.Fprintf(&input, "k:%d:%s\n", i, padding)
	}

	_, stderr, code := runClient(t, bins.client, input.Bytes(), ipcPath, "produce", "big_topic")
	if code != 0 {
		t.Fatalf("produce %d messages failed: code=%d stderr=%q", totalMsgs, code, stderr)
	}

	subCmd := exec.Command(bins.client, ipcPath, "subscribe", "big_topic", "big_reader")
	subStdout, err := subCmd.StdoutPipe()
	if err != nil {
		t.Fatalf("StdoutPipe: %v", err)
	}
	if err := subCmd.Start(); err != nil {
		t.Fatalf("start big_reader: %v", err)
	}
	defer func() {
		_ = subCmd.Process.Signal(syscall.SIGINT)
		_ = subCmd.Wait()
	}()

	reader := bufio.NewReader(subStdout)
	confirm, err := reader.ReadString('\n')
	if err != nil || strings.TrimSpace(confirm) != "subscribed to big_topic" {
		t.Fatalf("confirm = %q, err = %v", confirm, err)
	}

	for i := 0; i < totalMsgs; i++ {
		line, err := reader.ReadString('\n')
		if err != nil {
			t.Fatalf("read message %d/%d failed: %v", i, totalMsgs, err)
		}
		want := fmt.Sprintf("k:%d:%s", i, padding)
		if strings.TrimSpace(line) != want {
			t.Fatalf("message %d mismatch: got %q, want %q", i, strings.TrimSpace(line), want)
		}
	}

	var meta consumer.Metadata
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		out, _, code := runClient(t, bins.client, nil, ipcPath, "info", "big_reader")
		if code == 0 && json.Unmarshal([]byte(strings.TrimSpace(out)), &meta) == nil && meta.Offset == totalMsgs {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if meta.Offset != totalMsgs {
		t.Fatalf("big_reader offset = %d, want %d", meta.Offset, totalMsgs)
	}
}

func TestE2EGhostConsumerEvictedAfterKill9(t *testing.T) {
	bins := buildBinaries(t)
	srv := startServerProcess(t, bins.server)
	ipcPath := srv.ipcPath

	_, _, code := runClient(t, bins.client, nil, ipcPath, "create", "ghost_topic")
	if code != 0 {
		t.Fatalf("create ghost_topic failed: code=%d", code)
	}

	// Start subscriber and kill it abruptly with SIGKILL (kill -9 -> cannot send OpDisconnect).
	sub1 := exec.Command(bins.client, ipcPath, "subscribe", "ghost_topic", "ghost_c")
	out1, _ := sub1.StdoutPipe()
	if err := sub1.Start(); err != nil {
		t.Fatalf("start sub1: %v", err)
	}
	if confirm, err := bufio.NewReader(out1).ReadString('\n'); err != nil || strings.TrimSpace(confirm) != "subscribed to ghost_topic" {
		_ = sub1.Process.Kill()
		t.Fatalf("sub1 confirm = %q, err = %v", confirm, err)
	}
	_ = sub1.Process.Kill()
	_ = sub1.Wait()

	// Reconnecting with the SAME name must evict the dead ghost session and succeed!
	sub2 := exec.Command(bins.client, ipcPath, "subscribe", "ghost_topic", "ghost_c")
	out2, _ := sub2.StdoutPipe()
	if err := sub2.Start(); err != nil {
		t.Fatalf("start sub2: %v", err)
	}
	defer func() {
		_ = sub2.Process.Signal(syscall.SIGINT)
		_ = sub2.Wait()
	}()

	r2 := bufio.NewReader(out2)
	confirm2, err := r2.ReadString('\n')
	if err != nil || strings.TrimSpace(confirm2) != "subscribed to ghost_topic" {
		t.Fatalf("reconnect after kill -9 failed: confirm=%q err=%v", confirm2, err)
	}

	_, _, code = runClient(t, bins.client, []byte("alive:yes\n"), ipcPath, "produce", "ghost_topic")
	if code != 0 {
		t.Fatalf("produce after ghost eviction failed: code=%d", code)
	}
	line, err := r2.ReadString('\n')
	if err != nil || strings.TrimSpace(line) != "alive:yes" {
		t.Fatalf("sub2 line = %q, want alive:yes (err=%v)", line, err)
	}
}

func TestE2EMalformedGarbageRecovery(t *testing.T) {
	bins := buildBinaries(t)
	srv := startServerProcess(t, bins.server)
	ipcPath := srv.ipcPath

	_, _, code := runClient(t, bins.client, nil, ipcPath, "create", "resilient")
	if code != 0 {
		t.Fatalf("create resilient failed: code=%d", code)
	}

	// Inject raw garbage directly into Main FIFO (like `echo hello > $IPC`).
	f, err := os.OpenFile(ipcPath, os.O_WRONLY, 0)
	if err != nil {
		t.Fatalf("open main fifo for garbage write: %v", err)
	}
	_, _ = f.Write([]byte("hello\n"))
	_ = f.Close()

	// Give server a brief moment to detect ErrMalformedPacket and drain garbage.
	time.Sleep(30 * time.Millisecond)

	out, stderr, code := runClient(t, bins.client, nil, ipcPath, "list")
	if code != 0 || strings.TrimSpace(out) != "resilient" {
		t.Fatalf("server failed to recover after garbage input: code=%d out=%q stderr=%q", code, out, stderr)
	}
}

func TestE2EProduceGracefulCtrlCAndInvalidIPC(t *testing.T) {
	bins := buildBinaries(t)
	srv := startServerProcess(t, bins.server)
	ipcPath := srv.ipcPath

	// Invalid IPC path on produce MUST exit with code 1 (not 3).
	if _, _, code := runClient(t, bins.client, []byte("k:v\n"), "/tmp/no_such_server_99999", "produce", "orders"); code != 1 {
		t.Fatalf("produce invalid IPC: got exit code %d, want 1", code)
	}

	_, _, code := runClient(t, bins.client, nil, ipcPath, "create", "interactive")
	if code != 0 {
		t.Fatalf("create interactive failed: code=%d", code)
	}

	// Start interactive produce with an open stdin pipe, then send SIGINT (Ctrl+C).
	prodCmd := exec.Command(bins.client, ipcPath, "produce", "interactive")
	stdinPipe, err := prodCmd.StdinPipe()
	if err != nil {
		t.Fatalf("StdinPipe: %v", err)
	}
	defer stdinPipe.Close()

	if err := prodCmd.Start(); err != nil {
		t.Fatalf("start produce: %v", err)
	}

	// Write one valid line, give it a moment to send, then send SIGINT.
	_, _ = stdinPipe.Write([]byte("hello:world\n"))
	time.Sleep(80 * time.Millisecond)

	if err := prodCmd.Process.Signal(syscall.SIGINT); err != nil {
		t.Fatalf("SIGINT produce: %v", err)
	}

	done := make(chan error, 1)
	go func() {
		done <- prodCmd.Wait()
	}()

	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("produce did not exit cleanly with code 0 on SIGINT: %v", err)
		}
	case <-time.After(2 * time.Second):
		_ = prodCmd.Process.Kill()
		t.Fatal("produce hung on SIGINT (Ctrl+C)")
	}
}
