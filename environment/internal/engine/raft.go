package engine

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"halyard/wire"
)

func (n *Node) lastIndex() uint64 { return n.log[len(n.log)-1].Index }

func (n *Node) termAt(idx uint64) uint64 {
	if idx == 0 || idx > n.lastIndex() {
		return 0
	}
	return n.log[idx].Term
}

func (n *Node) resetElectionLocked() {
	base := n.cfg.ElectionTimeout
	jitter := time.Duration(n.rng.Int63n(int64(base)))
	n.electionAt = time.Now().Add(base + jitter)
}

func (n *Node) persistMetaLocked() error {
	b := wire.EncodeMeta(wire.Meta{Term: n.term, VotedFor: n.votedFor})
	tmp := filepath.Join(n.dir, "meta.json.tmp")
	final := filepath.Join(n.dir, "meta.json")
	f, err := os.OpenFile(tmp, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o644)
	if err != nil {
		return err
	}
	if _, err := f.Write(b); err != nil {
		_ = f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	return os.Rename(tmp, final)
}

func (n *Node) becomeFollowerLocked(term uint64, leader int, persist bool) {
	oldTerm := n.term
	n.term = term
	if term > oldTerm {
		n.votedFor = 0
	}
	if persist || term != oldTerm {
		_ = n.persistMetaLocked()
	}
	n.state = stateFollower
	if leader > 0 {
		n.leaderID = leader
	}
	n.resetElectionLocked()
	n.broadcastLocked()
}

// persistWALAppendLocked appends entries as one WAL record and fsyncs.
func (n *Node) persistWALAppendLocked(entries []wire.LogEntry) error {
	if len(entries) == 0 {
		return nil
	}
	rec := wire.EncodeWALBatch(entries)
	if _, err := n.walFile.Write(rec); err != nil {
		return err
	}
	return n.walFile.Sync()
}

// rewriteWALLocked rewrites the WAL atomically from the in-memory log.
func (n *Node) rewriteWALLocked() error {
	tmp := filepath.Join(n.dir, "wal.log.tmp")
	final := filepath.Join(n.dir, "wal.log")
	f, err := os.OpenFile(tmp, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o644)
	if err != nil {
		return err
	}
	for start := 1; start < len(n.log); start += 64 {
		end := start + 64
		if end > len(n.log) {
			end = len(n.log)
		}
		if _, err := f.Write(wire.EncodeWALBatch(n.log[start:end])); err != nil {
			_ = f.Close()
			return err
		}
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmp, final); err != nil {
		return err
	}
	if n.walFile != nil {
		_ = n.walFile.Close()
	}
	nf, err := os.OpenFile(final, os.O_RDWR, 0o644)
	if err != nil {
		return err
	}
	if _, err := nf.Seek(0, 2); err != nil {
		_ = nf.Close()
		return err
	}
	n.walFile = nf
	return nil
}

func (n *Node) signalReplicatorsLocked() {
	for _, ch := range n.repl {
		select {
		case ch <- struct{}{}:
		default:
		}
	}
}

func (n *Node) signalReplicator(peer int) {
	if ch := n.repl[peer]; ch != nil {
		select {
		case ch <- struct{}{}:
		default:
		}
	}
}

// appendLocalLocked persists a new entry at the end of the leader log.
func (n *Node) appendLocalLocked(cmd []byte) (uint64, error) {
	idx := n.lastIndex() + 1
	e := wire.LogEntry{Index: idx, Term: n.term, Cmd: cmd}
	n.log = append(n.log, e)
	if err := n.persistWALAppendLocked([]wire.LogEntry{e}); err != nil {
		n.log = n.log[:idx]
		return 0, err
	}
	if n.quorum <= 1 {
		n.advanceCommitLocked()
	}
	n.broadcastLocked()
	n.signalReplicatorsLocked()
	return idx, nil
}

func (n *Node) electionLoop() {
	tick := time.NewTicker(5 * time.Millisecond)
	defer tick.Stop()
	for {
		select {
		case <-n.stopCh:
			return
		case <-tick.C:
		}
		n.mu.Lock()
		if n.closed {
			n.mu.Unlock()
			return
		}
		if n.state != stateLeader && time.Now().After(n.electionAt) {
			n.startElectionLocked()
		}
		n.mu.Unlock()
	}
}

func (n *Node) startElectionLocked() {
	n.term++
	n.votedFor = n.id
	n.state = stateCandidate
	n.leaderID = 0
	n.votes = map[int]bool{n.id: true}
	_ = n.persistMetaLocked()
	n.resetElectionLocked()
	if 1 >= n.quorum {
		n.becomeLeaderLocked()
		return
	}
	term := n.term
	lastIdx := n.lastIndex()
	lastTerm := n.termAt(lastIdx)
	for _, peer := range n.peerID {
		go n.requestVote(peer, term, lastIdx, lastTerm)
	}
}

func (n *Node) requestVote(peer int, term, lastIdx, lastTerm uint64) {
	req := wire.Envelope{Type: wire.MsgVote, From: n.id, Term: term, Candidate: n.id, LastIndex: lastIdx, LastTerm: lastTerm}
	resp, err := n.peers[peer].call(req, 300*time.Millisecond)
	if err != nil {
		return
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.closed {
		return
	}
	if resp.Term > n.term {
		n.becomeFollowerLocked(resp.Term, 0, true)
		return
	}
	if n.state != stateCandidate || n.term != term || !resp.Granted {
		return
	}
	n.votes[peer] = true
	count := 0
	for _, v := range n.votes {
		if v {
			count++
		}
	}
	if count >= n.quorum {
		n.becomeLeaderLocked()
	}
}

func (n *Node) becomeLeaderLocked() {
	if n.state == stateLeader {
		return
	}
	n.state = stateLeader
	n.leaderID = n.id
	last := n.lastIndex()
	for _, peer := range n.peerID {
		n.nextIndex[peer] = last + 1
		n.matchIndex[peer] = 0
	}
	// A fresh leader must commit a barrier in its own term before serving.
	idx, err := n.appendLocalLocked(nil)
	if err == nil {
		n.readyIdx = idx
	}
	n.broadcastLocked()
	n.signalReplicatorsLocked()
}

func (n *Node) handleVote(req wire.Envelope) wire.Envelope {
	n.mu.Lock()
	defer n.mu.Unlock()
	resp := wire.Envelope{Type: wire.MsgVoteResp, From: n.id, Term: n.term}
	if n.closed {
		return resp
	}
	if req.Term < n.term {
		resp.Granted = false
		return resp
	}
	if req.Term > n.term {
		n.becomeFollowerLocked(req.Term, 0, false)
	}
	lastIdx := n.lastIndex()
	lastTerm := n.termAt(lastIdx)
	upToDate := req.LastTerm > lastTerm || (req.LastTerm == lastTerm && req.LastIndex >= lastIdx)
	if (n.votedFor == 0 || n.votedFor == req.Candidate) && upToDate {
		n.votedFor = req.Candidate
		_ = n.persistMetaLocked()
		n.resetElectionLocked()
		resp.Granted = true
	}
	resp.Term = n.term
	return resp
}

func (n *Node) handleAppend(req wire.Envelope) wire.Envelope {
	n.mu.Lock()
	defer n.mu.Unlock()
	resp := wire.Envelope{Type: wire.MsgAppendResp, From: n.id, Term: n.term}
	if n.closed {
		return resp
	}
	if req.Term < n.term {
		return resp
	}
	if req.Term > n.term {
		n.becomeFollowerLocked(req.Term, req.From, true)
	} else if n.state != stateFollower {
		n.state = stateFollower
	}
	n.leaderID = req.From
	n.resetElectionLocked()
	resp.Term = n.term
	if req.PrevIndex > n.lastIndex() {
		resp.Conflict = n.lastIndex() + 1
		return resp
	}
	if req.PrevIndex > 0 && n.termAt(req.PrevIndex) != req.PrevTerm {
		ct := n.termAt(req.PrevIndex)
		ci := req.PrevIndex
		for ci > 1 && n.termAt(ci-1) == ct {
			ci--
		}
		resp.Conflict = ci
		resp.ConflictT = ct
		return resp
	}
	oldLast := n.lastIndex()
	truncated := false
	appended := false
	for i, e := range req.Entries {
		idx := req.PrevIndex + 1 + uint64(i)
		if idx <= n.lastIndex() {
			if n.log[idx].Term != e.Term {
				n.log = n.log[:idx]
				truncated = true
				for _, ne := range req.Entries[i:] {
					n.log = append(n.log, ne)
				}
				appended = true
				break
			}
			continue
		}
		for _, ne := range req.Entries[i:] {
			n.log = append(n.log, ne)
		}
		appended = true
		break
	}
	if truncated {
		if err := n.rewriteWALLocked(); err != nil {
			resp.Success = false
			return resp
		}
	} else if appended && n.lastIndex() > oldLast {
		if err := n.persistWALAppendLocked(n.log[oldLast+1:]); err != nil {
			resp.Success = false
			return resp
		}
	}
	if req.Commit > n.commitIdx {
		limit := req.Commit
		if limit > n.lastIndex() {
			limit = n.lastIndex()
		}
		if limit > n.commitIdx {
			n.commitIdx = limit
			n.broadcastLocked()
		}
	}
	resp.Success = true
	resp.MatchIdx = req.PrevIndex + uint64(len(req.Entries))
	return resp
}

func (n *Node) handleProbe(req wire.Envelope) wire.Envelope {
	n.mu.Lock()
	defer n.mu.Unlock()
	resp := wire.Envelope{Type: wire.MsgProbeResp, From: n.id, Term: n.term, Round: req.Round, ReadIndex: req.ReadIndex}
	if n.closed {
		return resp
	}
	if req.Term < n.term {
		return resp
	}
	if req.Term > n.term {
		n.becomeFollowerLocked(req.Term, req.From, true)
	}
	if n.term == req.Term && (n.leaderID == 0 || n.leaderID == req.From) {
		n.state = stateFollower
		n.leaderID = req.From
		n.resetElectionLocked()
		resp.Term = n.term
		resp.Success = true
	}
	return resp
}

func (n *Node) advanceCommitLocked() {
	last := n.lastIndex()
	for idx := last; idx > n.commitIdx; idx-- {
		if n.termAt(idx) != n.term {
			continue
		}
		count := 1
		for _, peer := range n.peerID {
			if n.matchIndex[peer] >= idx {
				count++
			}
		}
		if count >= n.quorum {
			n.commitIdx = idx
			n.broadcastLocked()
			return
		}
	}
}

func (n *Node) replicateLoop(peer int) {
	interval := n.cfg.Heartbeat
	if interval <= 0 {
		interval = 10 * time.Millisecond
	}
	callTimeout := n.cfg.ElectionTimeout / 2
	if callTimeout < 20*time.Millisecond {
		callTimeout = 20 * time.Millisecond
	}
	if callTimeout > 300*time.Millisecond {
		callTimeout = 300 * time.Millisecond
	}
	timer := time.NewTimer(interval)
	defer timer.Stop()
	for {
		select {
		case <-n.stopCh:
			return
		case <-n.repl[peer]:
		case <-timer.C:
		}
		if !timer.Stop() {
			select {
			case <-timer.C:
			default:
			}
		}
		timer.Reset(interval)
		for {
			n.mu.Lock()
			if n.closed || n.state != stateLeader {
				n.mu.Unlock()
				break
			}
			term := n.term
			next := n.nextIndex[peer]
			if next < 1 {
				next = 1
			}
			if next > n.lastIndex()+1 {
				next = n.lastIndex() + 1
			}
			n.nextIndex[peer] = next
			prev := next - 1
			prevTerm := n.termAt(prev)
			var entries []wire.LogEntry
			if next <= n.lastIndex() {
				count := n.lastIndex() - next + 1
				if count > 128 {
					count = 128
				}
				entries = make([]wire.LogEntry, 0, count)
				for i := next; i <= n.lastIndex() && uint64(len(entries)) < count; i++ {
					entries = append(entries, n.log[i])
				}
			}
			commit := n.commitIdx
			n.mu.Unlock()
			req := wire.Envelope{Type: wire.MsgAppend, From: n.id, Term: term, PrevIndex: prev, PrevTerm: prevTerm, Entries: entries, Commit: commit}
			resp, err := n.peers[peer].call(req, callTimeout)
			if err != nil {
				break
			}
			n.mu.Lock()
			if resp.Term > n.term {
				n.becomeFollowerLocked(resp.Term, 0, true)
				n.mu.Unlock()
				break
			}
			if n.closed || n.state != stateLeader || n.term != term {
				n.mu.Unlock()
				break
			}
			if resp.Success {
				if resp.MatchIdx > n.matchIndex[peer] {
					n.matchIndex[peer] = resp.MatchIdx
				}
				if resp.MatchIdx+1 > n.nextIndex[peer] {
					n.nextIndex[peer] = resp.MatchIdx + 1
				}
				n.advanceCommitLocked()
				more := n.nextIndex[peer] <= n.lastIndex()
				n.mu.Unlock()
				if more {
					continue
				}
				break
			}
			ni := resp.Conflict
			if ni < 1 {
				ni = 1
			}
			if ni > n.lastIndex()+1 {
				ni = n.lastIndex() + 1
			}
			if ni >= n.nextIndex[peer] && n.nextIndex[peer] > 1 {
				ni = n.nextIndex[peer] - 1
			}
			n.nextIndex[peer] = ni
			n.mu.Unlock()
			continue
		}
	}
}

func (n *Node) applyLoop() {
	for {
		n.mu.Lock()
		for !n.closed && n.appliedIdx >= n.commitIdx {
			ch := n.stateCh
			n.mu.Unlock()
			select {
			case <-ch:
			case <-n.stopCh:
				return
			}
			n.mu.Lock()
		}
		if n.closed {
			n.mu.Unlock()
			return
		}
		next := n.appliedIdx + 1
		if next > n.lastIndex() || next > n.commitIdx {
			n.mu.Unlock()
			continue
		}
		entry := n.log[next]
		delay := n.cfg.ApplyDelay
		n.mu.Unlock()
		if delay > 0 {
			select {
			case <-time.After(delay):
			case <-n.stopCh:
				return
			}
		}
		n.mu.Lock()
		if n.closed {
			n.mu.Unlock()
			return
		}
		if next <= n.commitIdx && next <= n.lastIndex() {
			if len(entry.Cmd) > 0 {
				if k, v, ok := wire.DecodePut(entry.Cmd); ok {
					n.kv[k] = v
				}
			}
			n.appliedIdx = next
			n.broadcastLocked()
		}
		n.mu.Unlock()
	}
}

// Put appends a key/value mutation on the leader and waits until it is
// committed and applied by the local state machine.
func (n *Node) Put(ctx context.Context, key, value string) error {
	n.mu.Lock()
	if n.closed {
		n.mu.Unlock()
		return ErrClosed
	}
	if n.state != stateLeader {
		n.mu.Unlock()
		return ErrNotLeader
	}
	term := n.term
	idx, err := n.appendLocalLocked(wire.EncodePut(key, value))
	if err != nil {
		n.mu.Unlock()
		return fmt.Errorf("engine: append: %w", err)
	}
	for {
		if n.closed {
			n.mu.Unlock()
			return ErrClosed
		}
		if n.state != stateLeader || n.term != term {
			n.mu.Unlock()
			return ErrNotLeader
		}
		if n.appliedIdx >= idx {
			n.mu.Unlock()
			return nil
		}
		ch := n.stateCh
		n.mu.Unlock()
		select {
		case <-ch:
		case <-ctx.Done():
			return ctx.Err()
		case <-n.stopCh:
			return ErrClosed
		}
		n.mu.Lock()
	}
}
