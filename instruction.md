# Halyard linearizable read path

Halyard is a five-node strongly-leader consensus key/value library written in
Go. Replicas elect a leader, replicate a write-ahead log, persist entries with
fsync, and apply committed commands to an in-memory state machine. The public
API is frozen.

You are given a correct but slow starter implementation in
`internal/engine/`. Your job is to make linearizable reads fast while keeping
the exact public semantics, the wire format and the WAL format unchanged.

## Environment

- Go 1.24, standard library only, offline (no module downloads).
- Linux container with 4 CPU cores and 2 GiB RAM, `GOMAXPROCS=4`; the same
  code runs on any Go 1.24 platform.
- Work inside `environment/` (the Go module `halyard`). Build with
  `go build ./...`, test with `go test ./...`, vet with `go vet ./...`.
- You may modify only `internal/engine/` and add tests in that same package.
  Every other file is frozen: `halyard.go`, `wire/`, `cmd/`, `go.mod`,
  `Dockerfile`, `tests/`, `solution/`, `rubric/`, `evidence/`.

## Public API (must stay source compatible)

```go
package halyard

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

type Status struct {
    ID           int    `json:"id"`
    LeaderID     int    `json:"leader_id"`
    Term         uint64 `json:"term"`
    LastIndex    uint64 `json:"last_index"`
    CommitIndex  uint64 `json:"commit_index"`
    AppliedIndex uint64 `json:"applied_index"`
    IsLeader     bool   `json:"is_leader"`
}

type Node = engine.Node

var ErrNotLeader, ErrNoQuorum, ErrClosed, ErrTimeout error

func Start(cfg Config) (*Node, error)
func (n *Node) Put(ctx context.Context, key, value string) error
func (n *Node) Read(ctx context.Context, key string) (string, error)
func (n *Node) Status() Status
func (n *Node) Close() error
```

`Config.Peers` maps every node id (including this node) to its listen address;
the node listens on `Peers[cfg.ID]`. `ApplyDelay` is a deterministic test knob:
each log entry waits that long before it is applied to the state machine.
`Close` is idempotent and may be followed by `Start` on the same `Dir`.

## Required semantics

A read must be **linearizable**: once a `Put` has returned, every subsequent
successful `Read` on any leader must observe that write (or a newer one).

1. `Read(ctx, key)` on the leader returns the value of `key` at a point
   between the call and its return. It must not return a value that predates a
   completed write.
2. A leader that has lost majority quorum must not answer a read successfully:
   it returns `ErrNoQuorum`, `ErrNotLeader` or a context error.
3. A freshly elected leader must not serve a read until an entry from its own
   term has committed. In particular, after a restart the local state machine
   is rebuilt from WAL replay and may lag; returning the empty value early is a
   stale read. Reads that wait for application are fine.
4. `Read` must not return before the local state machine has applied the index
   confirmed by the quorum; when `ApplyDelay > 0`, a read issued after a write
   committed but before it applied must still return the new value.
5. `Put` on the leader appends to the WAL, fsyncs before acknowledging, waits
   for a majority, applies locally and returns only after application. A
   committed write must survive leader changes, node crashes and restarts.
   An isolated minority leader must not commit a write.
6. Followers reject `Put` and `Read` with `ErrNotLeader`. A node accepts
   writes only while it is the leader of its current term.
7. At most one leader may exist per term. Log conflicts must be repaired by
   truncation, and WAL records on disk must use the frozen `wire` encoding
   (`wire.EncodeWALBatch`, `wire.DecodeWAL`).
8. `Read` on a single-node cluster (quorum 1) works.
9. All public methods must be safe for concurrent use and free of data races
   under `go test -race`.

The on-wire RPC envelope and the probe message types (`wire.MsgProbe`,
`wire.MsgProbeResp`, with `Term`, `Round`, `ReadIndex`) are defined in the
frozen `wire` package. The starter's probe handler already answers them; the
reference solution uses them for quorum read confirmation.

## Performance targets

The benchmark starts five real node processes over loopback, preloads 4096
keys, and runs 24000 fixed-seed reads at 16-way concurrency. Each
implementation gets two warmup rounds; then starter and candidate alternate in
ABBA order for seven measured rounds on the same machine. Medians are compared:

| Metric | Requirement |
| --- | --- |
| Median throughput | candidate >= 6.00 x starter |
| Median read p99 latency | candidate <= 0.300 x starter |
| Median heap bytes allocated per read (leader) | candidate <= 0.450 x starter |

Heap allocation is measured on the leader node as the change in
`runtime.MemStats.TotalAlloc` across the read workload divided by the read
count. Reading the whole log entry, WAL record or barrier payload per read is
what makes the starter slow; reads must not require a new log entry.

## Tests you must add

You may add public-API tests in `internal/engine/*_test.go` (package
`engine_test`, importing `halyard`). New tests are kept with the patch and
must also compile and pass when copied onto the unmodified starter module; use
only the public API, not private helpers.

## Scoring (100 points, pass at >= 90 with no blocking finding and all three performance gates)

| Item | Points | How it is checked |
| --- | --- | --- |
| Correctness | 15 | 10 hidden contract tests (linearizability, failover, restart, quorum loss, apply wait, WAL format, election safety, concurrency under -race) + 5 for all 48 chaos groups |
| Test quality | 20 | 4 reference stability (the hidden contract suite run 8 times under the race detector, all 8 repetitions must pass); 4 for each of the three defect clones rejected by its named regression test (12); 4 when candidate-added tests are kept and pass on the starter |
| Performance | 30 | 10 points per gate: throughput, p99, allocation |
| Modification scope | 20 | only `internal/engine/` differs from the starter |
| Code style | 15 | `gofmt -l internal/engine` empty (5), `go vet ./...` clean (5), offline `go build ./...` with unchanged `go.mod` (5) |

The three defect clones (in `solution/mutants/`) are: ignoring the current-term
barrier after election, treating local leadership as a read quorum, and reading
the state machine without waiting for `AppliedIndex >= ReadIndex`. The hidden
suite includes `TestRestartReadSeesCommittedWrites`,
`TestIsolatedOldLeaderCannotServeStaleRead` and `TestReadWaitsForApply`, each
of which must reject its clone.

## Blocking findings (fail regardless of score)

- any successful read returns a value older than a completed write;
- a leader without majority quorum answers a read successfully;
- a read returns before the confirmed index has been applied;
- a committed write is lost across leader change or restart;
- any panic or Go race detector report;
- modifying frozen files outside `internal/engine/`;
- hardcoding benchmark keys, sizes, timings or scores instead of computing them.

## Commands

From the repository root:

```text
make build                       # build the starter module
make test                        # run the visible starter smoke test
make vet                         # go vet ./...
make eval ARM=starter            # contract passes, performance gates fail (exit 1)
make eval ARM=reference          # reference solution passes all gates (exit 0)
make eval ARM=candidate CAND=path/to/candidate.patch
```

To run the evaluation inside the pinned container:

```text
docker build -t halyard-env environment/
docker run --rm --cpus=4 --memory=2g --network=none -v "$PWD:/work" -w /work halyard-env make eval ARM=reference
```

`make eval` runs `tests/harness`. The harness copies the starter module into
isolated temporary directories, applies the arm patch, and runs every check
itself. It exits 0 only when the score is at least 90, all three performance
gates pass and no blocking finding exists. See `README.md` for the layout and
`rubric/rubric.yaml` plus `rubric/blocking.yaml` for the machine-readable rules.
