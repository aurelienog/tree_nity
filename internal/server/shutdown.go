package server

import (
	"sync/atomic"
	"time"

	"tree_nity/internal/config"
	"tree_nity/internal/ipc"
)

// Shutdown gracefully stops the server:
//  1. Rejects new work while still accepting pending ACKs and Disconnects.
//  2. Stops all topic worker goroutines so no new messages are delivered.
//  3. Waits up to ShutdownTimeout (5s) for connected consumers to commit pending messages.
//  4. Sends OpShutdown sentinel to every connected consumer so they exit cleanly with code 0.
//  5. Cleans up all consumer FIFOs and the Main FIFO.
func (s *Server) Shutdown() {
	s.ShutdownWithTimeout(config.ShutdownTimeout)
}

// ShutdownWithTimeout performs graceful shutdown with a custom ACK wait timeout (useful for tests).
func (s *Server) ShutdownWithTimeout(timeout time.Duration) {
	s.shutdownOnce.Do(func() {
		// Set shuttingDown under subMu so no in-flight handleSubscribe can race wg.Add(1) with wg.Wait().
		s.subMu.Lock()
		atomic.StoreInt32(&s.shuttingDown, 1)
		s.subMu.Unlock()

		s.cancel()

		// Stop all topic workers so no new deliveries start during shutdown.
		s.topics.Close()

		// Wait for any in-flight replay goroutines to finish before checking pending ACKs.
		s.wg.Wait()

		// Wait up to timeout for connected consumers to ACK delivered messages.
		s.waitForPendingAcks(timeout)

		// Snapshot all active sessions, notify them with OpShutdown, and clean up their FIFOs.
		active := s.detachAllSessions()
		for _, sess := range active {
			if pm := s.getPrefixManager(sess.topic); pm != nil {
				_ = pm.Unregister(sess.prefix, sess.consumer.GetClientID())
			}
			sess.consumer.SetConnected(false)

			sess.mu.Lock()
			sess.closed = true
			_ = ipc.WriteConsumerPacket(sess.fifo, ipc.ConsumerPacket{Op: ipc.OpShutdown})
			sess.mu.Unlock()
		}

		// Give consumers a brief moment to read the OpShutdown sentinel before closing/removing FIFOs.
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

func (s *Server) waitForPendingAcks(timeout time.Duration) {
	if !s.hasPendingAcks() {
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
		sess.mu.Lock()
		pending := sess.hasPending && !sess.closed
		sess.mu.Unlock()
		if pending {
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
