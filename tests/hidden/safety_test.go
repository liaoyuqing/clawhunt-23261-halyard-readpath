package hidden

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	halyard "halyard"
	"halyard/wire"
)

// TestNoQuorumRejectsWritesAndReads isolates the leader: without a majority it
// must fail writes and reads rather than acknowledge or serve a stale value.
func TestNoQuorumRejectsWritesAndReads(t *testing.T) {
	f := newFixture(t, 5, plainNet(), 0, 300*time.Millisecond)
	f.startAll()
	leader := f.waitLeader(6 * time.Second)
	f.putLeader("nq", "v1", 5*time.Second)
	f.mustRead("nq", "v1", 3*time.Second)

	f.netw.Isolate(leader)
	ctx, cancel := context.WithTimeout(context.Background(), 800*time.Millisecond)
	err := f.nodes[leader].Put(ctx, "nq", "v2")
	cancel()
	if err == nil {
		t.Fatalf("isolated leader accepted a write without a majority")
	}
	ctx, cancel = context.WithTimeout(context.Background(), 1000*time.Millisecond)
	got, rerr := f.nodes[leader].Read(ctx, "nq")
	cancel()
	if rerr == nil {
		t.Fatalf("isolated leader served read %q without a majority", got)
	}
	f.netw.Heal()
	f.waitLeader(6 * time.Second)
	f.putLeader("nq", "v2", 6*time.Second)
	f.mustRead("nq", "v2", 5*time.Second)
}

// TestFollowerRejectsClientOps checks that only the leader serves the public
// Put and Read operations.
func TestFollowerRejectsClientOps(t *testing.T) {
	f := newFixture(t, 5, plainNet(), 0, 400*time.Millisecond)
	f.startAll()
	leader := f.waitLeader(6 * time.Second)
	checked := 0
	for id := 1; id <= f.n; id++ {
		if id == leader {
			continue
		}
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		perr := f.nodes[id].Put(ctx, "x", "y")
		_, rerr := f.nodes[id].Read(ctx, "x")
		cancel()
		if !errors.Is(perr, halyard.ErrNotLeader) {
			t.Fatalf("follower %d Put error = %v, want ErrNotLeader", id, perr)
		}
		if !errors.Is(rerr, halyard.ErrNotLeader) {
			t.Fatalf("follower %d Read error = %v, want ErrNotLeader", id, rerr)
		}
		checked++
	}
	if checked < 3 {
		t.Fatalf("expected at least 3 followers, checked %d", checked)
	}
}

// TestAtMostOneLeaderPerTerm samples every node's status while the cluster is
// healthy and confirms that no term has two leaders.
func TestAtMostOneLeaderPerTerm(t *testing.T) {
	f := newFixture(t, 5, plainNet(), 0, 400*time.Millisecond)
	f.startAll()
	f.waitLeader(6 * time.Second)
	deadline := time.Now().Add(900 * time.Millisecond)
	for time.Now().Before(deadline) {
		leaders := make(map[uint64][]int)
		for id := 1; id <= f.n; id++ {
			st := f.nodes[id].Status()
			if st.IsLeader {
				leaders[st.Term] = append(leaders[st.Term], id)
			}
		}
		for term, ids := range leaders {
			if len(ids) > 1 {
				t.Fatalf("term %d has multiple leaders: %v", term, ids)
			}
		}
		time.Sleep(3 * time.Millisecond)
	}
}

// TestConcurrentLinearizable exercises concurrent writes and reads through the
// public API. Every worker owns one key, so each read must observe exactly the
// worker's latest completed write. Run under -race by the grader.
func TestConcurrentLinearizable(t *testing.T) {
	f := newFixture(t, 5, plainNet(), 0, 500*time.Millisecond)
	f.startAll()
	f.waitLeader(6 * time.Second)
	const workers = 6
	const iterations = 12
	errCh := make(chan error, workers)
	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			key := fmt.Sprintf("worker-%d", w)
			last := "init"
			for i := 0; i < iterations; i++ {
				val := fmt.Sprintf("w%d-i%d", w, i)
				if err := f.putErr(key, val, 8*time.Second); err != nil {
					errCh <- err
					return
				}
				last = val
				got, err := f.readLeader(key, 6*time.Second)
				if err != nil {
					errCh <- fmt.Errorf("worker %d read %s: %w", w, key, err)
					return
				}
				if got != last {
					errCh <- fmt.Errorf("worker %d read %s = %q, want %q", w, key, got, last)
					return
				}
			}
		}(w)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		if err != nil {
			t.Fatal(err)
		}
	}
	for w := 0; w < workers; w++ {
		key := fmt.Sprintf("worker-%d", w)
		want := fmt.Sprintf("w%d-i%d", w, iterations-1)
		f.mustRead(key, want, 5*time.Second)
	}
}

// TestWALFormatAndReplay inspects the on-disk WAL using the frozen wire
// decoder, then restarts the node on the same directory and reads the value
// back. The WAL must contain the encoded Put and a term barrier.
func TestWALFormatAndReplay(t *testing.T) {
	f := newFixture(t, 1, plainNet(), 0, 400*time.Millisecond)
	if err := f.startNode(1); err != nil {
		t.Fatalf("start: %v", err)
	}
	f.waitLeader(5 * time.Second)
	f.putLeader("wal-key", "wal-value", 5*time.Second)
	f.mustRead("wal-key", "wal-value", 3*time.Second)

	walPath := filepath.Join(f.dirs[1], "wal.log")
	data, err := os.ReadFile(walPath)
	if err != nil {
		t.Fatalf("read wal.log: %v", err)
	}
	entries, valid, derr := wire.DecodeWAL(data)
	if derr != nil {
		t.Fatalf("decode WAL: %v", derr)
	}
	if valid != len(data) || len(entries) < 2 {
		t.Fatalf("WAL valid=%d len=%d entries=%d, want a complete stream with barrier and put", valid, len(data), len(entries))
	}
	found := false
	for i, e := range entries {
		if e.Index != uint64(i+1) {
			t.Fatalf("entry %d has index %d", i, e.Index)
		}
		if k, v, ok := wire.DecodePut(e.Cmd); ok && k == "wal-key" && v == "wal-value" {
			found = true
		}
	}
	if !found {
		t.Fatalf("WAL does not contain the encoded Put entry")
	}
	f.stopNode(1)
	if err := f.startNode(1); err != nil {
		t.Fatalf("restart: %v", err)
	}
	f.waitLeader(5 * time.Second)
	f.mustRead("wal-key", "wal-value", 5*time.Second)
}
