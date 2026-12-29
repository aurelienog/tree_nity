package server

import (
	"sync"
	"sync/atomic"
	"time"

	"tree_nity/internal/config"
	"tree_nity/internal/ipc"
)

// Shutdown gracefully stops the server within ShutdownTimeout (5s):
//  1. Rejects new work while still accepting pending ACKs and Disconnects.
//  2. Stops all topic worker goroutines so no new messages are delivered.
//  3. Waits within the single global deadline for in-flight work and pending ACKs.
//  4. Sends OpShutdown sentinel to all connected consumers in parallel so they exit with code 0.
//  5. Cleans up all consumer FIFOs and the Main FIFO.
func (s *Server) Shutdown() {
	s.ShutdownWithTimeout(config.ShutdownTimeout)
}

// ShutdownWithTimeout performs graceful shutdown bounded by a single global deadline.
func (s *Server) ShutdownWithTimeout(timeout time.Duration) {
	s.shutdownOnce.Do(func() {
		deadline := time.Now().Add(timeout)

		// Set shuttingDown under subMu so no in-flight subscribe/produce can race wg.Add(1) with wg.Wait().
		s.subMu.Lock()
		atomic.StoreInt32(&s.shuttingDown, 1)
		s.subMu.Unlock()

		s.cancel()

		// Stop all topic workers so no new deliveries start during shutdown.
		s.topics.Close()

		// Wait for in-flight replay/produce goroutines up to the global deadline.
		waitGroupWithDeadline(&s.wg, deadline)

		// Wait for connected consumers to ACK delivered messages within remaining budget.
		if remaining := time.Until(deadline); remaining > 0 {
			s.waitForPendingAcks(remaining)
		}

		// Snapshot all active sessions and notify them in parallel with OpShutdown.
		active := s.detachAllSessions()
		var notifyWG sync.WaitGroup
		for _, sess := range active {
			if pm := s.getPrefixManager(sess.topic); pm != nil {
				_ = pm.Unregister(sess.prefix, sess.consumer.GetClientID())
			}
			sess.consumer.SetConnected(false)

			notifyWG.Add(1)
			go func(sess *activeSession) {
				defer notifyWG.Done()
				sess.mu.Lock()
				sess.closed = true
				_ = ipc.WriteConsumerPacketWithTimeout(sess.fifo, ipc.ConsumerPacket{Op: ipc.OpShutdown}, 200*time.Millisecond)
				sess.mu.Unlock()
			}(sess)
		}
		notifyWG.Wait()

		// Give consumers a brief moment to read OpShutdown before closing/removing FIFOs.
		if len(active) > 0 {
			time.Sleep(50 * time.Millisecond)
		}

		for _, sess := range active {
			sess.mu.Lock()
			_ = ipc.CloseAndRemove(sess.fifo, sess.ipcPath)
			sess.mu.Unlock()
		}

		// Unlink the Main FIFO path BEFORE waking up Serve() so no new clients can connect
		// and the file is already gone by the time Serve() returns.
		_ = ipc.RemoveFIFO(s.mainFIFOPath)

		// Wake up the Serve() loop blocked in ReadRequest(s.mainFIFO).
		if s.mainFIFO != nil {
			if pkt, err := ipc.EncodeRequest(ipc.Request{Op: ipc.OpShutdown}); err == nil {
				_, _ = s.mainFIFO.Write(pkt)
			}
			_ = s.mainFIFO.Close()
		}
	})
}

func waitGroupWithDeadline(wg *sync.WaitGroup, deadline time.Time) {
	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()

	remaining := time.Until(deadline)
	if remaining <= 0 {
		select {
		case <-done:
		default:
		}
		return
	}

	timer := time.NewTimer(remaining)
	defer timer.Stop()

	select {
	case <-done:
	case <-timer.C:
	}
}

func (s *Server) waitForPendingAcks(timeout time.Duration) {
	if timeout <= 0 || !s.hasPendingAcks() {
		return
	}

	timer := time.NewTimer(timeout)
	defer timer.Stop()

	for s.hasPendingAcks() {
		select {
		case <-s.ackNotify:
		case <-timer.C:
			return
		}
	}
}

func (s *Server) hasPendingAcks() bool {
	s.sessionsMu.RLock()
	defer s.sessionsMu.RUnlock()

	for _, sess := range s.sessions {
		if sess.isPending() {
			return true
		}
	}
	return false
}

func (s *Server) detachAllSessions() []*activeSession {
	s.subMu.Lock()
	defer s.subMu.Unlock()

	s.sessionsMu.Lock()
	defer s.sessionsMu.Unlock()

	out := make([]*activeSession, 0, len(s.sessions))
	for id, sess := range s.sessions {
		out = append(out, sess)
		delete(s.sessions, id)
	}
	return out
}
