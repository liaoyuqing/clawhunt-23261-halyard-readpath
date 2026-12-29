package hidden

import (
	"context"
	"fmt"
	"testing"
	"time"

	"halyardtests/fault"
)

// TestLinearizableReadSeesCommittedWrites is the basic contract: a read on the
// leader must observe every write that already completed.
func TestLinearizableReadSeesCommittedWrites(t *testing.T) {
	f := newFixture(t, 5, plainNet(), 0, 400*time.Millisecond)
	f.startAll()
	f.waitLeader(6 * time.Second)
	for i := 0; i < 20; i++ {
		key := fmt.Sprintf("k%d", i)
		val := fmt.Sprintf("v%d", i)
		f.putLeader(key, val, 5*time.Second)
		f.mustRead(key, val, 3*time.Second)
	}
	// A missing key reads as the empty value.
	f.mustRead("absent", "", 3*time.Second)
}

// TestCommittedWriteSurvivesFailover closes the current leader and checks that
// the committed value is still readable from the new leader.
func TestCommittedWriteSurvivesFailover(t *testing.T) {
	f := newFixture(t, 5, plainNet(), 0, 400*time.Millisecond)
	f.startAll()
	leader := f.waitLeader(6 * time.Second)
	f.putLeader("durable", "v1", 5*time.Second)
	f.mustRead("durable", "v1", 3*time.Second)
	f.stopNode(leader)
	f.waitLeader(6*time.Second, leader)
	f.mustRead("durable", "v1", 5*time.Second)
	f.putLeader("durable", "v2", 5*time.Second)
	f.mustRead("durable", "v2", 3*time.Second)
}

// TestRestartReadSeesCommittedWrites restarts every replica with the same data
// directories while AppendEntries frames are dropped, so a newly elected
// leader cannot yet commit a barrier in its own term. A read must not answer
// from the restarted, empty state machine before that barrier is committed and
// applied. Once the network is healed the committed value must be readable.
// This blocks the stale-term-barrier mutant.
func TestRestartReadSeesCommittedWrites(t *testing.T) {
	f := newFixture(t, 5, plainNet(), 0, 400*time.Millisecond)
	f.startAll()
	f.waitLeader(6 * time.Second)
	f.putLeader("restart-key", "committed-value", 5*time.Second)
	f.mustRead("restart-key", "committed-value", 3*time.Second)
	f.stopAll()

	// Drop AppendEntries on every directed link; votes and read probes pass.
	for i := 1; i <= 5; i++ {
		for j := 1; j <= 5; j++ {
			if i != j {
				f.netw.SetLink(i, j, fault.Fault{DropAppend: true})
			}
		}
	}
	for i := 1; i <= 5; i++ {
		if err := f.startNode(i); err != nil {
			t.Fatalf("restart node %d: %v", i, err)
		}
	}
	leader := f.waitLeader(8 * time.Second)
	// While the leader's own-term barrier cannot replicate, a linearizable read
	// must not return the restarted state machine's stale value.
	ctx, cancel := context.WithTimeout(context.Background(), 700*time.Millisecond)
	got, err := f.nodes[leader].Read(ctx, "restart-key")
	cancel()
	if err == nil && got != "committed-value" {
		t.Fatalf("after restart leader %d read %q before its term barrier committed, want committed-value", leader, got)
	}
	for i := 1; i <= 5; i++ {
		for j := 1; j <= 5; j++ {
			if i != j {
				f.netw.SetLink(i, j, plainNet())
			}
		}
	}
	deadline := time.Now().Add(8 * time.Second)
	var last string
	for time.Now().Before(deadline) {
		v, rerr := f.readLeader("restart-key", 2*time.Second)
		if rerr == nil {
			if v != "committed-value" {
				t.Fatalf("after restart read %q, want committed-value", v)
			}
			f.putLeader("restart-key", "after-restart", 5*time.Second)
			f.mustRead("restart-key", "after-restart", 4*time.Second)
			return
		}
		last = rerr.Error()
		time.Sleep(15 * time.Millisecond)
	}
	t.Fatalf("restarted cluster never served the committed value: %s", last)
}

// TestIsolatedOldLeaderCannotServeStaleRead partitions the old leader from the
// rest of the cluster, lets the majority commit a newer value, then asks the
// old leader to read. It must not succeed with the old value. This blocks the
// no-quorum-read mutant.
func TestIsolatedOldLeaderCannotServeStaleRead(t *testing.T) {
	f := newFixture(t, 5, plainNet(), 0, 300*time.Millisecond)
	f.startAll()
	old := f.waitLeader(6 * time.Second)
	f.putLeader("split-key", "v1", 5*time.Second)
	f.mustRead("split-key", "v1", 3*time.Second)

	f.netw.Isolate(old)
	newLeader := f.waitLeader(6*time.Second, old)
	deadline := time.Now().Add(5 * time.Second)
	var putErr error
	for time.Now().Before(deadline) && !f.nodes[newLeader].Status().IsLeader {
		time.Sleep(5 * time.Millisecond)
	}
	for attempt := 0; attempt < 8; attempt++ {
		ctx, cancel := context.WithTimeout(context.Background(), 1200*time.Millisecond)
		putErr = f.nodes[newLeader].Put(ctx, "split-key", "v2")
		cancel()
		if putErr == nil {
			break
		}
		time.Sleep(20 * time.Millisecond)
		if nl, ok := f.findLeader(old); ok {
			newLeader = nl
		}
	}
	if putErr != nil {
		t.Fatalf("majority could not commit v2: %v", putErr)
	}
	// The old leader must reject the read or time out; returning v1 is a stale read.
	ctx, cancel := context.WithTimeout(context.Background(), 1500*time.Millisecond)
	got, err := f.nodes[old].Read(ctx, "split-key")
	cancel()
	if err == nil && got != "v2" {
		t.Fatalf("isolated old leader served stale read %q while majority committed v2", got)
	}
	// After healing, the old leader must step down and the write must be visible.
	f.netw.Heal()
	f.waitLeader(6 * time.Second)
	f.mustRead("split-key", "v2", 6*time.Second)
}

// TestReadWaitsForApply uses a deliberate application delay: a write is
// committed while the state machine has not applied it yet. A linearizable
// read must wait for the applied index and return the new value. This blocks
// the commit-suffices mutant.
func TestReadWaitsForApply(t *testing.T) {
	f := newFixture(t, 5, plainNet(), 250*time.Millisecond, 4*time.Second)
	f.startAll()
	leader := f.waitLeader(8 * time.Second)
	f.putLeader("apply-key", "old", 8*time.Second)
	f.mustRead("apply-key", "old", 5*time.Second)

	base := f.nodes[leader].Status()
	target := base.LastIndex + 1
	done := make(chan error, 1)
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 12*time.Second)
		defer cancel()
		done <- f.nodes[leader].Put(ctx, "apply-key", "new")
	}()
	waitUntil(t, 4*time.Second, "write committed but not yet applied", func() bool {
		st := f.nodes[leader].Status()
		return st.CommitIndex >= target && st.AppliedIndex < target
	})
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
	got, err := f.nodes[leader].Read(ctx, "apply-key")
	cancel()
	if err != nil {
		t.Fatalf("read while apply pending: %v", err)
	}
	if got != "new" {
		t.Fatalf("read returned %q while commit was applied after read start; want new", got)
	}
	if err := <-done; err != nil {
		t.Fatalf("put: %v", err)
	}
}
