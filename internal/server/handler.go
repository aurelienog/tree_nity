package server

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strings"
	"syscall"

	"tree_nity/internal/config"
	"tree_nity/internal/consumer"
	"tree_nity/internal/ipc"
	"tree_nity/internal/message"
	"tree_nity/internal/topic"
)

func (s *Server) handleRequest(req ipc.Request) {
	// During graceful shutdown, keep processing ACK and Disconnect, but reject new work.
	if s.isShuttingDown() && req.Op != ipc.OpAck && req.Op != ipc.OpDisconnect {
		s.reply(req.ReplyPath, ipc.Response{
			ExitCode: config.ExitIPCError,
			ErrMsg:   "server is shutting down",
		})
		return
	}

	switch req.Op {
	case ipc.OpCreate:
		s.handleCreate(req)
	case ipc.OpList:
		s.handleList(req)
	case ipc.OpInfo:
		s.handleInfo(req)
	case ipc.OpTopicExists:
		s.handleTopicExists(req)
	case ipc.OpProduce:
		s.dispatchProduce(req)
	case ipc.OpSubscribe:
		s.handleSubscribe(req)
	case ipc.OpAck:
		s.handleAck(req)
	case ipc.OpDisconnect:
		s.handleDisconnect(req)
	default:
		s.reply(req.ReplyPath, ipc.Response{
			ExitCode: config.ExitGeneralError,
			ErrMsg:   fmt.Sprintf("unknown operation code: %d", req.Op),
		})
	}
}

// dispatchProduce runs handleProduce in its own goroutine so Serve() stays responsive
// for ACKs and other topics remain independent.
func (s *Server) dispatchProduce(req ipc.Request) {
	s.subMu.Lock()
	if s.isShuttingDown() {
		s.subMu.Unlock()
		s.reply(req.ReplyPath, ipc.Response{
			ExitCode: config.ExitIPCError,
			ErrMsg:   "server is shutting down",
		})
		return
	}
	s.wg.Add(1)
	s.subMu.Unlock()

	go func() {
		defer s.wg.Done()
		s.handleProduce(req)
	}()
}

func (s *Server) handleCreate(req ipc.Request) {
	_, err := s.topics.Create(req.Topic)
	if err != nil {
		code := uint8(config.ExitTopicError)
		if errors.Is(err, topic.ErrInvalidTopicName) {
			code = config.ExitGeneralError
		}
		s.reply(req.ReplyPath, ipc.Response{
			ExitCode: code,
			ErrMsg:   err.Error(),
		})
		return
	}

	s.ensurePrefixManager(req.Topic)
	s.reply(req.ReplyPath, ipc.Response{
		ExitCode: config.ExitSuccess,
	})
}

func (s *Server) handleList(req ipc.Request) {
	names := s.topics.List()
	s.reply(req.ReplyPath, ipc.Response{
		ExitCode: config.ExitSuccess,
		Payload:  []byte(strings.Join(names, ",")),
	})
}

func (s *Server) handleInfo(req ipc.Request) {
	if err := validateClientID(req.ClientID); err != nil {
		s.reply(req.ReplyPath, ipc.Response{
			ExitCode: config.ExitGeneralError,
			ErrMsg:   err.Error(),
		})
		return
	}

	c, err := s.consumers.Get(req.ClientID)
	if err != nil {
		s.reply(req.ReplyPath, ipc.Response{
			ExitCode: config.ExitTopicError,
			ErrMsg:   err.Error(),
		})
		return
	}

	data, err := json.Marshal(c.GetMetadata())
	if err != nil {
		s.reply(req.ReplyPath, ipc.Response{
			ExitCode: config.ExitGeneralError,
			ErrMsg:   err.Error(),
		})
		return
	}

	s.reply(req.ReplyPath, ipc.Response{
		ExitCode: config.ExitSuccess,
		Payload:  data,
	})
}

func (s *Server) handleTopicExists(req ipc.Request) {
	if err := topic.ValidateName(req.Topic); err != nil {
		s.reply(req.ReplyPath, ipc.Response{
			ExitCode: config.ExitGeneralError,
			ErrMsg:   err.Error(),
		})
		return
	}
	if !s.topics.Exists(req.Topic) {
		s.reply(req.ReplyPath, ipc.Response{
			ExitCode: config.ExitTopicError,
			ErrMsg:   topic.ErrTopicNotFound.Error(),
		})
		return
	}
	s.reply(req.ReplyPath, ipc.Response{ExitCode: config.ExitSuccess})
}

func (s *Server) handleProduce(req ipc.Request) {
	tp, err := s.topics.Get(req.Topic)
	if err != nil {
		code := uint8(config.ExitTopicError)
		if errors.Is(err, topic.ErrInvalidTopicName) {
			code = config.ExitGeneralError
		}
		s.reply(req.ReplyPath, ipc.Response{
			ExitCode: code,
			ErrMsg:   err.Error(),
		})
		return
	}

	msg, err := message.New(req.Key, req.Value)
	if err != nil {
		s.reply(req.ReplyPath, ipc.Response{
			ExitCode: config.ExitGeneralError,
			ErrMsg:   err.Error(),
		})
		return
	}

	offset, err := tp.Publish(s.ctx, msg)
	if err != nil {
		code := uint8(config.ExitIPCError)
		errMsg := err.Error()
		if errors.Is(err, message.ErrMessageTooLarge) {
			code = config.ExitGeneralError
		} else if s.isShuttingDown() || errors.Is(err, topic.ErrTopicClosed) || errors.Is(err, context.Canceled) {
			errMsg = "server is shutting down"
		}
		s.reply(req.ReplyPath, ipc.Response{
			ExitCode: code,
			ErrMsg:   errMsg,
		})
		return
	}

	s.reply(req.ReplyPath, ipc.Response{
		ExitCode: config.ExitSuccess,
		Offset:   offset,
	})
}

func (s *Server) handleSubscribe(req ipc.Request) {
	if err := validateClientID(req.ClientID); err != nil {
		s.reply(req.ReplyPath, ipc.Response{
			ExitCode: config.ExitGeneralError,
			ErrMsg:   err.Error(),
		})
		return
	}

	tp, err := s.topics.Get(req.Topic)
	if err != nil {
		code := uint8(config.ExitTopicError)
		if errors.Is(err, topic.ErrInvalidTopicName) {
			code = config.ExitGeneralError
		}
		s.reply(req.ReplyPath, ipc.Response{
			ExitCode: code,
			ErrMsg:   err.Error(),
		})
		return
	}

	s.subMu.Lock()

	// Re-check shuttingDown under subMu so wg.Add(1) can never race with wg.Wait().
	if s.isShuttingDown() {
		s.subMu.Unlock()
		s.reply(req.ReplyPath, ipc.Response{
			ExitCode: config.ExitIPCError,
			ErrMsg:   "server is shutting down",
		})
		return
	}

	consumerPath := s.consumerIPCPath(req.ClientID)

	existing, err := s.consumers.Get(req.ClientID)
	if err == nil && existing.IsConnected() {
		oldSess := s.getSession(req.ClientID)
		if oldSess != nil && oldSess.clientPID > 0 && !isProcessAlive(oldSess.clientPID) {
			// Previous consumer died abruptly (e.g. kill -9): evict ghost session before reconnecting.
			s.disconnectSessionLocked(req.ClientID, oldSess)
		} else {
			s.subMu.Unlock()
			s.reply(req.ReplyPath, ipc.Response{
				ExitCode: config.ExitTopicError,
				ErrMsg:   "duplicate active subscriber name",
			})
			return
		}
	}

	// Open the dedicated Consumer FIFO BEFORE mutating stored metadata so failures leave state clean.
	fifo, err := ipc.OpenServerFIFO(consumerPath)
	if err != nil {
		s.subMu.Unlock()
		s.reply(req.ReplyPath, ipc.Response{
			ExitCode: config.ExitIPCError,
			ErrMsg:   err.Error(),
		})
		return
	}

	var c *consumer.Consumer
	var startOffset uint32

	if existing != nil {
		var reqOff *uint32
		if req.HasOffset {
			v := req.Offset
			reqOff = &v
		} else if existing.GetTopic() != req.Topic {
			zero := uint32(0)
			reqOff = &zero
		}
		startOffset, err = consumer.ResolveOffset(existing, reqOff)
		if err != nil {
			_ = ipc.CloseAndRemove(fifo, consumerPath)
			s.subMu.Unlock()
			s.reply(req.ReplyPath, ipc.Response{
				ExitCode: config.ExitGeneralError,
				ErrMsg:   err.Error(),
			})
			return
		}
		existing.UpdateSubscription(req.Topic, req.Prefix, consumerPath)
		c = existing
	} else {
		c = consumer.NewConsumer(consumer.Metadata{
			ClientID: req.ClientID,
			Topic:    req.Topic,
			Offset:   0,
			Prefix:   req.Prefix,
			IPCPath:  consumerPath,
		})
		var reqOff *uint32
		if req.HasOffset {
			v := req.Offset
			reqOff = &v
		}
		startOffset, err = consumer.ResolveOffset(c, reqOff)
		if err != nil {
			_ = ipc.CloseAndRemove(fifo, consumerPath)
			s.subMu.Unlock()
			s.reply(req.ReplyPath, ipc.Response{
				ExitCode: config.ExitGeneralError,
				ErrMsg:   err.Error(),
			})
			return
		}
		if err := s.consumers.Register(c); err != nil {
			_ = ipc.CloseAndRemove(fifo, consumerPath)
			s.subMu.Unlock()
			s.reply(req.ReplyPath, ipc.Response{
				ExitCode: config.ExitTopicError,
				ErrMsg:   err.Error(),
			})
			return
		}
	}

	c.SetConnected(true)
	sess := &activeSession{
		consumer:      c,
		fifo:          fifo,
		ipcPath:       consumerPath,
		topic:         req.Topic,
		prefix:        req.Prefix,
		clientPID:     req.ClientPID,
		nextToDeliver: startOffset,
	}

	// Lock sess.mu BEFORE registering in PrefixManager so live messages wait until replay finishes.
	sess.mu.Lock()

	s.sessionsMu.Lock()
	s.sessions.Insert(req.ClientID, sess)
	s.sessionsMu.Unlock()

	pm := s.ensurePrefixManager(req.Topic)
	_ = pm.Register(req.Prefix, req.ClientID)

	// Register replay goroutine with WaitGroup BEFORE releasing subMu.
	s.wg.Add(1)
	s.subMu.Unlock()

	// Respond to client BEFORE draining replay messages so the client can open its Consumer FIFO.
	s.reply(req.ReplyPath, ipc.Response{
		ExitCode:    config.ExitSuccess,
		Offset:      startOffset,
		ConsumerIPC: consumerPath,
	})

	// Deliver historical messages matching the prefix in strict offset order.
	go func() {
		defer s.wg.Done()
		var failed bool
		defer func() {
			sess.mu.Unlock()
			if failed {
				s.disconnectSession(req.ClientID, sess)
			}
		}()

		if sess.closed || s.isShuttingDown() {
			return
		}
		history := tp.GetFromOffset(startOffset)
		for _, msg := range history {
			if sess.closed || s.isShuttingDown() {
				return
			}
			if sess.clientPID > 0 && !isProcessAlive(sess.clientPID) {
				failed = true
				return
			}
			if !matchesPrefix(msg.Key, sess.prefix) {
				continue
			}
			if err := writeDeliverPacket(sess, msg); err != nil {
				fmt.Fprintf(os.Stderr, "server: replay to %s failed: %v\n", req.ClientID, err)
				failed = true
				return
			}
		}
	}()
}

func (s *Server) handleAck(req ipc.Request) {
	// Protocol contract: client commits nextOffset = msg.Offset + 1.
	if req.Offset == 0 {
		return
	}

	c, err := s.consumers.Get(req.ClientID)
	if err != nil {
		return
	}

	currentTopic := c.GetTopic()
	if req.Topic != "" && req.Topic != currentTopic {
		return
	}

	tp, err := s.topics.Get(currentTopic)
	if err != nil {
		return
	}

	ackedMsgOffset := req.Offset - 1
	if ackedMsgOffset >= tp.MessageCount() {
		return
	}

	if err := consumer.Commit(c, ackedMsgOffset); err != nil {
		return
	}
	c.UpdateLastSeen()

	if sess := s.getSession(req.ClientID); sess != nil {
		// Uses sess.ackMu (never sess.mu) so ACKs never deadlock with an active replay.
		sess.markAcked(c.GetOffset())
	}
	s.notifyAck()
}

func (s *Server) handleDisconnect(req ipc.Request) {
	s.disconnectConsumer(req.ClientID)
	s.reply(req.ReplyPath, ipc.Response{ExitCode: config.ExitSuccess})
}

func (s *Server) disconnectConsumer(clientID string) {
	s.subMu.Lock()
	defer s.subMu.Unlock()
	s.disconnectSessionLocked(clientID, nil)
}

func (s *Server) disconnectSession(clientID string, expected *activeSession) {
	s.subMu.Lock()
	defer s.subMu.Unlock()
	s.disconnectSessionLocked(clientID, expected)
}

// disconnectSessionLocked cleans up clientID's active session. Caller MUST hold s.subMu.
// If expected != nil, it only disconnects if the current session matches expected (prevents ABA races).
func (s *Server) disconnectSessionLocked(clientID string, expected *activeSession) {
	s.sessionsMu.Lock()
	entry := s.sessions.Get(clientID)
	if entry == nil {
		s.sessionsMu.Unlock()
		return
	}
	sess, ok := entry.Value.(*activeSession)
	if !ok || (expected != nil && sess != expected) {
		s.sessionsMu.Unlock()
		return
	}
	s.sessions.Delete(clientID)
	s.sessionsMu.Unlock()

	if pm := s.getPrefixManager(sess.topic); pm != nil {
		_ = pm.Unregister(sess.prefix, clientID)
	}

	// Keep consumer metadata in HashMap (for info & reconnect); only mark disconnected.
	sess.consumer.SetConnected(false)
	sess.clearPending()

	sess.mu.Lock()
	sess.closed = true
	_ = ipc.CloseAndRemove(sess.fifo, sess.ipcPath)
	sess.mu.Unlock()

	s.notifyAck()
}

func (s *Server) reply(replyPath string, resp ipc.Response) {
	if replyPath == "" {
		return
	}
	if err := ipc.SendResponse(replyPath, resp); err != nil {
		fmt.Fprintf(os.Stderr, "server: send response to %s failed: %v\n", replyPath, err)
	}
}

func validateClientID(id string) error {
	meta := &consumer.Metadata{
		ClientID: id,
		Topic:    "placeholder",
	}
	return meta.Validate()
}

// isProcessAlive checks whether a Linux process with pid still exists and is not a zombie.
func isProcessAlive(pid uint32) bool {
	if pid == 0 {
		return true
	}
	err := syscall.Kill(int(pid), 0)
	if err != nil && !errors.Is(err, syscall.EPERM) {
		return false
	}
	// On Linux, unreaped zombies still succeed kill(pid, 0); check /proc/<pid>/stat state.
	data, err := os.ReadFile(fmt.Sprintf("/proc/%d/stat", pid))
	if err == nil {
		if idx := bytes.LastIndexByte(data, ')'); idx >= 0 && idx+2 < len(data) {
			if data[idx+2] == 'Z' {
				return false
			}
		}
	}
	return true
}
