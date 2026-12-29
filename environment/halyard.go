// Package halyard is the public API of the Halyard five-node consensus library.
// Frozen: candidates may only modify internal/engine/.
package halyard

import "halyard/internal/engine"

type Config = engine.Config
type Status = engine.Status
type Node = engine.Node

var (
	ErrNotLeader = engine.ErrNotLeader
	ErrNoQuorum  = engine.ErrNoQuorum
	ErrClosed    = engine.ErrClosed
	ErrTimeout   = engine.ErrTimeout
)

// Start starts one node and joins it to the cluster described by cfg.Peers.
func Start(cfg Config) (*Node, error) { return engine.Start(cfg) }
