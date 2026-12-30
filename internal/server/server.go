package server

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"

	"tree_nity/internal/consumer"
	"tree_nity/internal/ipc"
	"tree_nity/internal/message"
	"tree_nity/internal/structures"
	"tree_nity/internal/topic"
)

const consumerDeliverTimeout = 300 * time.Millisecond

// activeSession tracks the runtime IPC state of a currently connected consumer.
type activeSession struct {
	mu            sync.Mutex // serializes replay + live writes on this consumer's FIFO
	ackMu         sync.Mutex // short-lived lock ONLY for hasPending & lastDelivered (never held during I/O)
	consumer      *consumer.Consumer
	fifo          *os.File
	ipcPath       string
	topic         string
	prefix        string
	clientPID     uint32
	nextToDeliver uint32
	hasPending    bool
	lastDelivered uint32
	closed        bool
}

func (a *activeSession) markDelivered(offset uint32) {
	a.ackMu.Lock()
	a.lastDelivered = offset
	a.hasPending = true
	a.ackMu.Unlock()
}

func (a *activeSession) markAcked(committedOffset uint32) {
	a.ackMu.Lock()
	if a.hasPending && committedOffset > a.lastDelivered {
		a.hasPending = false
	}
	a.ackMu.Unlock()
}

func (a *activeSession) clearPending() {
	a.ackMu.Lock()
	a.hasPending = false
	a.ackMu.Unlock()
}

func (a *activeSession) isPending() bool {
	a.ackMu.Lock()
	p := a.hasPending
	a.ackMu.Unlock()
	return p
}

// Server is the central Treenity message queue broker coordinating IPC, topics, and consumers.
type Server struct {
	mainFIFOPath string
	mainFIFO     *os.File

	topics    *topic.Manager
	consumers *consumer.ConsumerManager

	prefixMu sync.RWMutex
	prefixes map[string]*consumer.PrefixManager // one PrefixManager (Trie) per topic

	subMu      sync.Mutex // serializes subscribe/disconnect/shutdown transitions
	sessionsMu sync.RWMutex
	sessions   *structures.HashMap // clientID -> *activeSession (uses custom HashMap)

	shuttingDown int32 // atomic flag: 1 once shutdown begins
	shutdownOnce sync.Once
	ackNotify    chan struct{}
	ctx          context.Context
	cancel       context.CancelFunc
	wg           sync.WaitGroup
}

// DefaultIPCPath returns the standard PID-based Main FIFO path in os.TempDir().
func DefaultIPCPath() string {
	return filepath.Join(os.TempDir(), fmt.Sprintf("treenity.server.%d", os.Getpid()))
}

// New creates a Server using the default PID-based Main FIFO path.
func New() *Server {
	return NewWithPath(DefaultIPCPath())
}

// NewWithPath creates a Server bound to a specific Main FIFO path (useful for isolated tests).
func NewWithPath(mainFIFOPath string) *Server {
	ctx, cancel := context.WithCancel(context.Background())
	s := &Server{
		mainFIFOPath: mainFIFOPath,
		consumers:    consumer.NewConsumerManager(),
		prefixes:     make(map[string]*consumer.PrefixManager),
		sessions:     structures.NewHashMap(16),
		ackNotify:    make(chan struct{}, 1),
		ctx:          ctx,
		cancel:       cancel,
	}
	s.topics = topic.NewManager(s.onTopicMessage)
	return s
}

// IPCPath returns the server's Main IPC endpoint path.
func (s *Server) IPCPath() string {
	return s.mainFIFOPath
}

// Start creates and opens the server's Main FIFO endpoint.
func (s *Server) Start() error {
	f, err := ipc.OpenServerFIFO(s.mainFIFOPath)
	if err != nil {
		return err
	}
	s.mainFIFO = f
	return nil
}

// Serve reads and dispatches client requests from the Main FIFO until Shutdown stops the loop.
func (s *Server) Serve() error {
	if s.mainFIFO == nil {
		return errors.New("server not started")
	}

	for {
		req, err := ipc.ReadRequest(s.mainFIFO)
		if err != nil {
			if s.isShuttingDown() || errors.Is(err, os.ErrClosed) || errors.Is(err, io.EOF) {
				return nil
			}
			fmt.Fprintf(os.Stderr, "server: read request error: %v\n", err)
			if errors.Is(err, ipc.ErrMalformedPacket) {
				ipc.DrainFIFO(s.mainFIFO)
			}
			continue
		}

		// Internal wake-up sentinel sent by Shutdown() to exit the read loop cleanly.
		if req.Op == ipc.OpShutdown {
			return nil
		}

		s.handleRequest(req)
	}
}

func (s *Server) isShuttingDown() bool {
	return atomic.LoadInt32(&s.shuttingDown) == 1
}

func (s *Server) consumerIPCPath(clientID string) string {
	return fmt.Sprintf("%s.%s", s.mainFIFOPath, clientID)
}

func (s *Server) getPrefixManager(topicName string) *consumer.PrefixManager {
	s.prefixMu.RLock()
	defer s.prefixMu.RUnlock()
	return s.prefixes[topicName]
}

func (s *Server) ensurePrefixManager(topicName string) *consumer.PrefixManager {
	s.prefixMu.Lock()
	defer s.prefixMu.Unlock()
	pm, ok := s.prefixes[topicName]
	if !ok {
		pm = consumer.NewPrefixManager()
		s.prefixes[topicName] = pm
	}
	return pm
}

func (s *Server) getSession(clientID string) *activeSession {
	s.sessionsMu.RLock()
	defer s.sessionsMu.RUnlock()
	entry := s.sessions.Get(clientID)
	if entry == nil {
		return nil
	}
	sess, _ := entry.Value.(*activeSession)
	return sess
}

// onTopicMessage is called by each topic's dedicated worker goroutine whenever a new message is stored.
func (s *Server) onTopicMessage(topicName string, msg message.Message) {
	if s.isShuttingDown() {
		return
	}

	pm := s.getPrefixManager(topicName)
	if pm == nil {
		return
	}

	clientIDs := pm.Match(msg.Key)
	for _, clientID := range clientIDs {
		if s.isShuttingDown() {
			return
		}
		sess := s.getSession(clientID)
		if sess == nil {
			continue
		}
		s.deliverToSession(topicName, sess, msg)
	}
}

func (s *Server) deliverToSession(topicName string, sess *activeSession, msg message.Message) {
	if sess.clientPID > 0 && !isProcessAlive(sess.clientPID) {
		go s.disconnectSession(sess.consumer.GetClientID(), sess)
		return
	}

	sess.mu.Lock()
	if sess.closed || sess.topic != topicName || !matchesPrefix(msg.Key, sess.prefix) || msg.Offset < sess.nextToDeliver {
		sess.mu.Unlock()
		return
	}
	err := writeDeliverPacket(sess, msg)
	clientID := sess.consumer.GetClientID()
	sess.mu.Unlock()

	if err != nil {
		fmt.Fprintf(os.Stderr, "server: deliver to %s failed (evicting dead session): %v\n", clientID, err)
		go s.disconnectSession(clientID, sess)
	}
}

// writeDeliverPacket writes msg to sess.fifo with a bounded deadline. Caller MUST hold sess.mu.
func writeDeliverPacket(sess *activeSession, msg message.Message) error {
	pkt := ipc.ConsumerPacket{
		Op:     ipc.OpDeliver,
		Offset: msg.Offset,
		Key:    msg.Key,
		Value:  msg.Value,
	}
	if err := ipc.WriteConsumerPacketWithTimeout(sess.fifo, pkt, consumerDeliverTimeout); err != nil {
		return err
	}
	sess.nextToDeliver = msg.Offset + 1
	sess.markDelivered(msg.Offset)
	return nil
}

func matchesPrefix(key []byte, prefix string) bool {
	if prefix == "" {
		return true
	}
	return bytes.HasPrefix(key, []byte(prefix))
}

func (s *Server) notifyAck() {
	select {
	case s.ackNotify <- struct{}{}:
	default:
	}
}
