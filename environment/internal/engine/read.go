package engine

import (
	"context"

	"halyard/wire"
)

// startReadLoops and stopReadLoops are hooks used by the reference read-index
// implementation. The starter has no background read machinery.
func (n *Node) startReadLoops() {}
func (n *Node) stopReadLoops()  {}

// Read returns the value of key with linearizable semantics.
//
// Starter implementation (deliberately slow): every Read serializes on readMu,
// appends a no-op barrier entry in the current term, waits for the barrier to
// replicate, commit and apply locally, and only then reads the state machine.
// This is correct but pays the full WAL fsync + replication + apply cost on
// every single read.
func (n *Node) Read(ctx context.Context, key string) (string, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}
	n.readMu.Lock()
	defer n.readMu.Unlock()

	n.mu.Lock()
	if n.closed {
		n.mu.Unlock()
		return "", ErrClosed
	}
	if n.state != stateLeader {
		n.mu.Unlock()
		return "", ErrNotLeader
	}
	term := n.term
	idx := n.lastIndex() + 1
	barrier := wire.LogEntry{Index: idx, Term: term}
	n.log = append(n.log, barrier)
	if err := n.persistWALAppendLocked([]wire.LogEntry{barrier}); err != nil {
		n.log = n.log[:idx]
		n.mu.Unlock()
		return "", err
	}
	n.advanceCommitLocked()
	n.broadcastLocked()
	n.signalReplicatorsLocked()

	for {
		if n.closed {
			n.mu.Unlock()
			return "", ErrClosed
		}
		if n.state != stateLeader || n.term != term {
			n.mu.Unlock()
			return "", ErrNotLeader
		}
		if n.appliedIdx >= idx {
			v := n.kv[key]
			n.mu.Unlock()
			return v, nil
		}
		ch := n.stateCh
		n.mu.Unlock()
		select {
		case <-ch:
		case <-ctx.Done():
			return "", ctx.Err()
		case <-n.stopCh:
			return "", ErrClosed
		}
		n.mu.Lock()
	}
}
