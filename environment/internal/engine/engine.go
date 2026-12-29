// Package engine implements the Halyard replicated key/value state machine.
// Only files in this package may be changed by a candidate.
package engine

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand"
	"net"
	"os"
	"path/filepath"
	"runtime"
	"sync"
	"sync/atomic"
	"time"

	"halyard/wire"
)

// Public sentinel errors (re-exported by package halyard).
var (
	ErrNotLeader = errors.New("halyard: not leader")
	ErrNoQuorum  = errors.New("halyard: no quorum")
	ErrClosed    = errors.New("halyard: node closed")
	ErrTimeout   = errors.New("halyard: timeout")
)

// Config describes one node. Peers maps every node ID (including this node)
// to its listen address. Zero durations select the defaults.
type Config struct {
	ID              int
	Dir             string
	Peers           map[int]string
	Heartbeat       time.Duration
	ElectionTimeout time.Duration
	ReadTimeout     time.Duration
	ApplyDelay      time.Duration
	RandSeed        int64
}

// Status is an immutable snapshot of a node's consensus state.
type Status struct {
	ID           int    `json:"id"`
	LeaderID     int    `json:"leader_id"`
	Term         uint64 `json:"term"`
	LastIndex    uint64 `json:"last_index"`
	CommitIndex  uint64 `json:"commit_index"`
	AppliedIndex uint64 `json:"applied_index"`
	IsLeader     bool   `json:"is_leader"`
}

const (
	stateFollower = iota
	stateCandidate
	stateLeader
)

type callResult struct {
	env wire.Envelope
	err error
}

// peerConn is an outbound RPC connection to one peer. It supports concurrent
// callers: requests are correlated with responses by Seq.
type peerConn struct {
	peer    int
	addr    string
	mu      sync.Mutex
	conn    net.Conn
	pending map[uint64]chan callResult
	seq     uint64
	closed  bool
}

func newPeerConn(peer int, addr string) *peerConn {
	return &peerConn{peer: peer, addr: addr, pending: make(map[uint64]chan callResult)}
}

func (p *peerConn) close() {
	p.mu.Lock()
	p.closed = true
	if p.conn != nil {
		_ = p.conn.Close()
		p.conn = nil
	}
	for seq, ch := range p.pending {
		select {
		case ch <- callResult{err: ErrClosed}:
		default:
		}
		delete(p.pending, seq)
	}
	p.mu.Unlock()
}

func (p *peerConn) failAllLocked(conn net.Conn, err error) {
	if p.conn == conn {
		p.conn = nil
	}
	for seq, ch := range p.pending {
		select {
		case ch <- callResult{err: err}:
		default:
		}
		delete(p.pending, seq)
	}
}

func (p *peerConn) readLoop(conn net.Conn) {
	for {
		frame, err := wire.ReadFrame(conn)
		if err != nil {
			p.mu.Lock()
			p.failAllLocked(conn, err)
			if p.conn == conn {
				_ = conn.Close()
			}
			p.mu.Unlock()
			return
		}
		var env wire.Envelope
		if json.Unmarshal(frame, &env) != nil {
			continue
		}
		p.mu.Lock()
		ch := p.pending[env.Seq]
		delete(p.pending, env.Seq)
		p.mu.Unlock()
		if ch != nil {
			select {
			case ch <- callResult{env: env}:
			default:
			}
		}
	}
}

func (p *peerConn) ensureConnLocked() error {
	if p.conn != nil {
		return nil
	}
	if p.closed {
		return ErrClosed
	}
	conn, err := net.DialTimeout("tcp", p.addr, 200*time.Millisecond)
	if err != nil {
		return err
	}
	p.conn = conn
	go p.readLoop(conn)
	return nil
}

func (p *peerConn) call(req wire.Envelope, timeout time.Duration) (wire.Envelope, error) {
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return wire.Envelope{}, ErrClosed
	}
	if err := p.ensureConnLocked(); err != nil {
		p.mu.Unlock()
		return wire.Envelope{}, err
	}
	p.seq++
	seq := p.seq
	payload, _ := json.Marshal(envelopeWithSeq(req, seq))
	ch := make(chan callResult, 1)
	p.pending[seq] = ch
	conn := p.conn
	werr := wire.WriteFrame(conn, payload)
	if werr != nil {
		delete(p.pending, seq)
		_ = conn.Close()
		if p.conn == conn {
			p.conn = nil
		}
		p.mu.Unlock()
		return wire.Envelope{}, werr
	}
	p.mu.Unlock()
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case res := <-ch:
		return res.env, res.err
	case <-timer.C:
		p.mu.Lock()
		delete(p.pending, seq)
		p.mu.Unlock()
		return wire.Envelope{}, ErrTimeout
	}
}

func envelopeWithSeq(req wire.Envelope, seq uint64) wire.Envelope {
	req.Seq = seq
	return req
}

// Node is one Halyard replica.
type Node struct {
	cfg    Config
	quorum int
	peerID []int

	mu         sync.Mutex
	id         int
	term       uint64
	votedFor   int
	leaderID   int
	state      int
	log        []wire.LogEntry
	commitIdx  uint64
	appliedIdx uint64
	readyIdx   uint64
	kv         map[string]string
	nextIndex  map[int]uint64
	matchIndex map[int]uint64
	votes      map[int]bool
	electionAt time.Time
	stateCh    chan struct{}
	rng        *rand.Rand

	// read path state (used by the reference read loop)
	readMu     sync.Mutex
	readQueue  []*readWaiter
	readWakeCh chan struct{}
	readRound  atomic.Uint64
	ackCh      chan ackMsg

	dir     string
	walFile *os.File
	peers   map[int]*peerConn
	repl    map[int]chan struct{}
	ln      net.Listener
	stopCh  chan struct{}
	closed  bool
	stopOne sync.Once
}

type readWaiter struct {
	key string
	ch  chan readResult
}

type readResult struct {
	value string
	err   error
}

// ackMsg carries one follower read-probe acknowledgement.
type ackMsg struct {
	round  uint64
	ok     bool
	higher bool
	term   uint64
}

// Start opens the WAL, binds the listener and starts all node goroutines.
func Start(cfg Config) (*Node, error) {
	if cfg.ID <= 0 {
		return nil, fmt.Errorf("engine: invalid node id %d", cfg.ID)
	}
	if cfg.Dir == "" {
		return nil, fmt.Errorf("engine: empty data dir")
	}
	if _, ok := cfg.Peers[cfg.ID]; !ok {
		return nil, fmt.Errorf("engine: peers must include self")
	}
	if cfg.Heartbeat <= 0 {
		cfg.Heartbeat = 10 * time.Millisecond
	}
	if cfg.ElectionTimeout <= 0 {
		cfg.ElectionTimeout = 150 * time.Millisecond
	}
	if cfg.ReadTimeout <= 0 {
		cfg.ReadTimeout = 400 * time.Millisecond
	}
	if cfg.RandSeed == 0 {
		cfg.RandSeed = time.Now().UnixNano() + int64(cfg.ID)*7919
	}

	n := &Node{
		cfg:        cfg,
		id:         cfg.ID,
		quorum:     len(cfg.Peers)/2 + 1,
		dir:        cfg.Dir,
		log:        []wire.LogEntry{{Index: 0, Term: 0}},
		kv:         make(map[string]string),
		nextIndex:  make(map[int]uint64),
		matchIndex: make(map[int]uint64),
		votes:      make(map[int]bool),
		stateCh:    make(chan struct{}),
		readWakeCh: make(chan struct{}),
		peers:      make(map[int]*peerConn),
		repl:       make(map[int]chan struct{}),
		stopCh:     make(chan struct{}),
		rng:        rand.New(rand.NewSource(cfg.RandSeed)),
	}
	for id := range cfg.Peers {
		if id != cfg.ID {
			n.peerID = append(n.peerID, id)
		}
	}
	sortInts(n.peerID)

	if err := os.MkdirAll(cfg.Dir, 0o755); err != nil {
		return nil, fmt.Errorf("engine: data dir: %w", err)
	}
	if err := n.loadState(); err != nil {
		return nil, err
	}
	ln, err := net.Listen("tcp", cfg.Peers[cfg.ID])
	if err != nil {
		return nil, fmt.Errorf("engine: listen %s: %w", cfg.Peers[cfg.ID], err)
	}
	n.ln = ln
	for _, id := range n.peerID {
		n.peers[id] = newPeerConn(id, cfg.Peers[id])
		n.repl[id] = make(chan struct{}, 1)
	}
	n.resetElectionLocked()

	go n.acceptLoop()
	go n.electionLoop()
	go n.applyLoop()
	for _, id := range n.peerID {
		go n.replicateLoop(id)
	}
	n.startReadLoops()
	return n, nil
}

func sortInts(a []int) {
	for i := 1; i < len(a); i++ {
		for j := i; j > 0 && a[j] < a[j-1]; j-- {
			a[j], a[j-1] = a[j-1], a[j]
		}
	}
}

func (n *Node) loadState() error {
	metaPath := filepath.Join(n.dir, "meta.json")
	if b, err := os.ReadFile(metaPath); err == nil {
		m, err := wire.DecodeMeta(b)
		if err != nil {
			return err
		}
		n.term = m.Term
		n.votedFor = m.VotedFor
	}
	walPath := filepath.Join(n.dir, "wal.log")
	b, err := os.ReadFile(walPath)
	if err != nil && !os.IsNotExist(err) {
		return fmt.Errorf("engine: read wal: %w", err)
	}
	entries, valid, _ := wire.DecodeWAL(b)
	n.log = append(n.log, entries...)
	f, err := os.OpenFile(walPath, os.O_CREATE|os.O_RDWR, 0o644)
	if err != nil {
		return fmt.Errorf("engine: open wal: %w", err)
	}
	if len(b) != valid {
		if err := f.Truncate(int64(valid)); err != nil {
			_ = f.Close()
			return err
		}
	}
	if _, err := f.Seek(0, 2); err != nil {
		_ = f.Close()
		return err
	}
	n.walFile = f
	return nil
}

func (n *Node) acceptLoop() {
	for {
		conn, err := n.ln.Accept()
		if err != nil {
			return
		}
		go n.serveConn(conn)
	}
}

func (n *Node) serveConn(conn net.Conn) {
	defer conn.Close()
	for {
		frame, err := wire.ReadFrame(conn)
		if err != nil {
			return
		}
		var peek struct {
			Type string `json:"t"`
			Op   string `json:"op"`
		}
		if json.Unmarshal(frame, &peek) != nil {
			return
		}
		if peek.Op != "" {
			var req wire.ClientRequest
			if json.Unmarshal(frame, &req) != nil {
				return
			}
			resp := n.handleClient(req)
			b, _ := json.Marshal(resp)
			if wire.WriteFrame(conn, b) != nil {
				return
			}
			continue
		}
		var env wire.Envelope
		if json.Unmarshal(frame, &env) != nil {
			return
		}
		var resp wire.Envelope
		switch env.Type {
		case wire.MsgVote:
			resp = n.handleVote(env)
		case wire.MsgAppend:
			resp = n.handleAppend(env)
		case wire.MsgProbe:
			resp = n.handleProbe(env)
		default:
			continue
		}
		resp.Seq = env.Seq
		b, _ := json.Marshal(resp)
		if wire.WriteFrame(conn, b) != nil {
			return
		}
	}
}

func (n *Node) handleClient(req wire.ClientRequest) wire.ClientResponse {
	timeout := time.Duration(req.TimeoutMS) * time.Millisecond
	if timeout <= 0 {
		timeout = 3 * time.Second
	}
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	resp := wire.ClientResponse{}
	switch req.Op {
	case "put":
		err := n.Put(ctx, req.Key, req.Value)
		fillClientError(&resp, err)
	case "read":
		v, err := n.Read(ctx, req.Key)
		fillClientError(&resp, err)
		if err == nil {
			resp.Value = v
		}
	case "status":
		st := n.Status()
		resp.OK = true
		resp.Status = &wire.NodeStatus{ID: st.ID, LeaderID: st.LeaderID, Term: st.Term, LastIndex: st.LastIndex, CommitIndex: st.CommitIndex, AppliedIndex: st.AppliedIndex, IsLeader: st.IsLeader}
	case "memstats":
		var ms runtime.MemStats
		runtime.ReadMemStats(&ms)
		resp.OK = true
		resp.TotalAlloc = ms.TotalAlloc
	default:
		resp.Error = "unknown op"
	}
	if !resp.OK {
		n.mu.Lock()
		resp.Leader = n.leaderID
		resp.Term = n.term
		n.mu.Unlock()
	}
	return resp
}

func fillClientError(resp *wire.ClientResponse, err error) {
	if err == nil {
		resp.OK = true
		return
	}
	switch {
	case errors.Is(err, ErrNotLeader):
		resp.Error = "not_leader"
	case errors.Is(err, ErrNoQuorum):
		resp.Error = "no_quorum"
	case errors.Is(err, ErrClosed):
		resp.Error = "closed"
	case errors.Is(err, context.DeadlineExceeded), errors.Is(err, ErrTimeout):
		resp.Error = "timeout"
	case errors.Is(err, context.Canceled):
		resp.Error = "canceled"
	default:
		resp.Error = err.Error()
	}
}

// Status returns a snapshot of the node state.
func (n *Node) Status() Status {
	n.mu.Lock()
	defer n.mu.Unlock()
	return Status{
		ID:           n.id,
		LeaderID:     n.leaderID,
		Term:         n.term,
		LastIndex:    n.lastIndex(),
		CommitIndex:  n.commitIdx,
		AppliedIndex: n.appliedIdx,
		IsLeader:     n.state == stateLeader,
	}
}

// Close releases listeners, files and goroutines. It is safe to call twice.
func (n *Node) Close() error {
	n.stopOne.Do(func() {
		n.mu.Lock()
		n.closed = true
		close(n.stopCh)
		n.broadcastLocked()
		readCh := n.readWakeCh
		n.mu.Unlock()
		closeReadWake(readCh)
		if n.ln != nil {
			_ = n.ln.Close()
		}
		for _, p := range n.peers {
			p.close()
		}
		n.mu.Lock()
		if n.walFile != nil {
			_ = n.walFile.Close()
			n.walFile = nil
		}
		n.mu.Unlock()
		n.stopReadLoops()
	})
	return nil
}

func closeReadWake(ch chan struct{}) {
	defer func() { _ = recover() }()
	close(ch)
}

// broadcastLocked wakes every goroutine waiting on state changes.
func (n *Node) broadcastLocked() {
	old := n.stateCh
	n.stateCh = make(chan struct{})
	close(old)
}

// wakeReadsLocked wakes a read loop blocked on the queue.
func (n *Node) wakeReadsLocked() {
	old := n.readWakeCh
	n.readWakeCh = make(chan struct{})
	close(old)
}
