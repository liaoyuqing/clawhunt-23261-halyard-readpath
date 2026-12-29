// Package wire defines the frozen on-disk and on-the-wire formats of Halyard.
// Candidates must not modify this package: the public API, the RPC framing and
// the WAL encoding are part of the problem contract.
package wire

import (
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
)

const (
	// MaxFrame is the largest single framed message accepted on any connection.
	MaxFrame = 16 << 20
)

var (
	ErrShortFrame = errors.New("wire: short frame")
	ErrFrameSize  = errors.New("wire: frame too large")
)

// WriteFrame writes one length-prefixed message.
func WriteFrame(w io.Writer, payload []byte) error {
	if len(payload) > MaxFrame {
		return ErrFrameSize
	}
	var hdr [4]byte
	binary.BigEndian.PutUint32(hdr[:], uint32(len(payload)))
	if _, err := w.Write(hdr[:]); err != nil {
		return err
	}
	_, err := w.Write(payload)
	return err
}

// ReadFrame reads one length-prefixed message.
func ReadFrame(r io.Reader) ([]byte, error) {
	var hdr [4]byte
	if _, err := io.ReadFull(r, hdr[:]); err != nil {
		return nil, err
	}
	n := binary.BigEndian.Uint32(hdr[:])
	if n == 0 {
		return []byte{}, nil
	}
	if n > MaxFrame {
		return nil, ErrFrameSize
	}
	buf := make([]byte, n)
	if _, err := io.ReadFull(r, buf); err != nil {
		return nil, err
	}
	return buf, nil
}

// LogEntry is one replicated log entry. A nil Cmd is a no-op barrier.
type LogEntry struct {
	Index uint64 `json:"i"`
	Term  uint64 `json:"t"`
	Cmd   []byte `json:"c,omitempty"`
}

// EncodePut encodes a key/value mutation for the state machine.
func EncodePut(key, value string) []byte {
	b := make([]byte, 4+len(key)+len(value))
	binary.BigEndian.PutUint32(b[:4], uint32(len(key)))
	copy(b[4:], key)
	copy(b[4+len(key):], value)
	return b
}

// DecodePut decodes a mutation produced by EncodePut.
func DecodePut(cmd []byte) (key, value string, ok bool) {
	if len(cmd) < 4 {
		return "", "", false
	}
	kl := int(binary.BigEndian.Uint32(cmd[:4]))
	if kl < 0 || 4+kl > len(cmd) {
		return "", "", false
	}
	return string(cmd[4 : 4+kl]), string(cmd[4+kl:]), true
}

// WAL record layout: 4-byte big-endian length, 4-byte CRC32 (IEEE) of the JSON
// payload, then a JSON-encoded WALBatch. Entries appear in strictly increasing
// index order starting at 1. A trailing partial record is ignored on load.
type WALBatch struct {
	Entries []LogEntry `json:"entries"`
}

// EncodeWALBatch encodes one WAL record containing entries.
func EncodeWALBatch(entries []LogEntry) []byte {
	payload, _ := json.Marshal(WALBatch{Entries: entries})
	out := make([]byte, 8+len(payload))
	binary.BigEndian.PutUint32(out[:4], uint32(len(payload)))
	binary.BigEndian.PutUint32(out[4:8], crc32.ChecksumIEEE(payload))
	copy(out[8:], payload)
	return out
}

// DecodeWAL reads a complete WAL byte stream. It returns the concatenated
// entries and the length of the valid prefix. A truncated or corrupt tail is
// not an error: the valid prefix is returned so a restarted node keeps every
// record that reached stable storage.
func DecodeWAL(data []byte) (entries []LogEntry, valid int, err error) {
	off := 0
	next := uint64(1)
	for off+8 <= len(data) {
		n := int(binary.BigEndian.Uint32(data[off : off+4]))
		want := binary.BigEndian.Uint32(data[off+4 : off+8])
		if n < 2 || n > MaxFrame || off+8+n > len(data) {
			break
		}
		payload := data[off+8 : off+8+n]
		if crc32.ChecksumIEEE(payload) != want {
			break
		}
		var batch WALBatch
		if json.Unmarshal(payload, &batch) != nil {
			break
		}
		ok := true
		for _, e := range batch.Entries {
			if e.Index != next {
				ok = false
				break
			}
			next++
		}
		if !ok {
			break
		}
		entries = append(entries, batch.Entries...)
		off += 8 + n
	}
	return entries, off, nil
}

// Meta is the durable election state: current term and vote.
type Meta struct {
	Term     uint64 `json:"term"`
	VotedFor int    `json:"voted_for"`
}

func EncodeMeta(m Meta) []byte {
	b, _ := json.Marshal(m)
	return b
}

func DecodeMeta(b []byte) (Meta, error) {
	var m Meta
	if len(b) == 0 {
		return m, nil
	}
	if err := json.Unmarshal(b, &m); err != nil {
		return m, fmt.Errorf("wire: meta: %w", err)
	}
	return m, nil
}

// Message types exchanged between Halyard nodes.
const (
	MsgVote       = "vote"
	MsgVoteResp   = "voteResp"
	MsgAppend     = "append"
	MsgAppendResp = "appendResp"
	MsgProbe      = "probe"
	MsgProbeResp  = "probeResp"
)

// Envelope is the node-to-node RPC message. Seq is assigned by the caller and
// echoed by the responder.
type Envelope struct {
	Seq  uint64 `json:"s"`
	Type string `json:"t"`
	From int    `json:"f"`
	Term uint64 `json:"tm"`

	Candidate int    `json:"ci,omitempty"`
	LastIndex uint64 `json:"li,omitempty"`
	LastTerm  uint64 `json:"lt,omitempty"`
	Granted   bool   `json:"g,omitempty"`

	PrevIndex uint64     `json:"pi,omitempty"`
	PrevTerm  uint64     `json:"pt,omitempty"`
	Entries   []LogEntry `json:"en,omitempty"`
	Commit    uint64     `json:"co,omitempty"`
	Success   bool       `json:"ok,omitempty"`
	MatchIdx  uint64     `json:"mi,omitempty"`
	Conflict  uint64     `json:"cf,omitempty"`
	ConflictT uint64     `json:"ct,omitempty"`

	Round     uint64 `json:"rd,omitempty"`
	ReadIndex uint64 `json:"ri,omitempty"`
}

// ClientRequest is the JSON op sent over TCP by test drivers and the bench.
type ClientRequest struct {
	Op        string `json:"op"`
	Key       string `json:"k,omitempty"`
	Value     string `json:"v,omitempty"`
	TimeoutMS int    `json:"to,omitempty"`
}

// NodeStatus is the read-only status snapshot returned to clients.
type NodeStatus struct {
	ID           int    `json:"id"`
	LeaderID     int    `json:"leader_id"`
	Term         uint64 `json:"term"`
	LastIndex    uint64 `json:"last_index"`
	CommitIndex  uint64 `json:"commit_index"`
	AppliedIndex uint64 `json:"applied_index"`
	IsLeader     bool   `json:"is_leader"`
}

// ClientResponse is the reply to a ClientRequest.
type ClientResponse struct {
	OK         bool        `json:"ok"`
	Error      string      `json:"err,omitempty"`
	Leader     int         `json:"ld,omitempty"`
	Term       uint64      `json:"tm,omitempty"`
	Value      string      `json:"v,omitempty"`
	Status     *NodeStatus `json:"st,omitempty"`
	TotalAlloc uint64      `json:"ta,omitempty"`
}
