# Reference solution

`reference.patch` is the reference optimization applied to the starter module in
`environment/`. It only touches `internal/engine/`: it rewrites `read.go`, adds
the matching fields in `engine.go` that are part of the starter baseline, and
adds `read_linearizable_test.go` (public-API linearizable-read tests, counted
by the rubric's candidate-test component).

## What it changes

The starter performs one WAL-fsynced no-op barrier log entry per read. The
reference implements a batched ReadIndex loop:

- Every queued read is coalesced into one round per leader.
- The leader captures `readIndex = commitIndex`, sends a lightweight probe to
  only `quorum-1` followers, and counts acknowledgements carrying the exact
  current term and round. No WAL write, replication or state-machine entry is
  produced by a read.
- A freshly elected leader serves no read until its own-term barrier has
  committed (`commitIndex >= readyIdx`).
- After a quorum confirms the round, the batch waits until
  `appliedIndex >= readIndex` and then answers every waiter from one snapshot.
- Probe acknowledgements are reused through a buffered channel; stale rounds
  are ignored by round tag; higher terms step the leader down.

## Mutants

`mutants/` contains three deliberately wrong variants applied on top of the
reference:

| Patch | Defect | Regression test that rejects it |
| --- | --- | --- |
| 01-stale-term-barrier.patch | skip the current-term barrier wait before serving reads | TestRestartReadSeesCommittedWrites |
| 02-serve-without-quorum.patch | treat local leadership as a read quorum | TestIsolatedOldLeaderCannotServeStaleRead |
| 03-skip-apply-wait.patch | read before appliedIndex reaches readIndex | TestReadWaitsForApply |
