// Package chaos runs 48 fixed-seed fault-injection groups against a five-node
// cluster: latency, reordering, duplicate frames, drops, leader isolation,
// leader crash and restart, followed by a full read-back of every committed
// key. A fixed seed makes the injected fault pattern reproducible.
package chaos

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"testing"
	"time"

	halyard "halyard"
	"halyardtests/fault"
)

var reportPath = flag.String("report", "", "write chaos report JSON to this path")

const groups = 48

type chaosReport struct {
	Version    string      `json:"version"`
	Groups     int         `json:"groups"`
	Passed     int         `json:"passed"`
	Failed     int         `json:"failed"`
	Seeds      []int64     `json:"seeds"`
	Fault      fault.Fault `json:"fault"`
	ElectionMS int         `json:"election_timeout_ms"`
	DurationMS int64       `json:"duration_ms"`
	Failures   []string    `json:"failures,omitempty"`
}

func TestMain(m *testing.M) {
	flag.Parse()
	os.Exit(m.Run())
}

func TestChaos48(t *testing.T) {
	start := time.Now()
	base := fault.Fault{Latency: time.Millisecond, Jitter: 3 * time.Millisecond, Drop: 12, Dup: 15, Reorder: 25}
	rep := chaosReport{
		Version: "1.0", Groups: groups, Fault: base, ElectionMS: 70,
	}
	for idx := 0; idx < groups; idx++ {
		seed := int64(20261230 + idx)
		rep.Seeds = append(rep.Seeds, seed)
		ok := t.Run(fmt.Sprintf("seed-%d", seed), func(t *testing.T) {
			if err := runChaos(t, seed, base); err != nil {
				rep.Failed++
				rep.Failures = append(rep.Failures, fmt.Sprintf("seed %d: %v", seed, err))
				t.Fatal(err)
			}
			rep.Passed++
		})
		if !ok {
			t.Logf("chaos seed %d failed", seed)
		}
	}
	rep.DurationMS = time.Since(start).Milliseconds()
	if *reportPath != "" {
		b, _ := json.MarshalIndent(rep, "", "  ")
		if err := os.WriteFile(*reportPath, append(b, '\n'), 0o644); err != nil {
			t.Fatalf("write report: %v", err)
		}
	}
}

type seedCluster struct {
	t      *testing.T
	netw   *fault.Network
	nodes  map[int]*halyard.Node
	dirs   map[int]string
	seed   int64
	skip   map[int]bool
	closed map[int]bool
}

func (c *seedCluster) startNode(id int) error {
	node, err := halyard.Start(halyard.Config{
		ID:              id,
		Dir:             c.dirs[id],
		Peers:           c.netw.Peers(id),
		ElectionTimeout: 70 * time.Millisecond,
		Heartbeat:       8 * time.Millisecond,
		ReadTimeout:     700 * time.Millisecond,
		RandSeed:        c.seed*131 + int64(id)*977 + int64(time.Now().UnixNano()%1000),
	})
	if err != nil {
		return err
	}
	c.nodes[id] = node
	c.closed[id] = false
	return nil
}

func (c *seedCluster) stopNode(id int) {
	if node, ok := c.nodes[id]; ok {
		_ = node.Close()
		delete(c.nodes, id)
	}
	c.closed[id] = true
}

func (c *seedCluster) leader() (int, bool) {
	for id := 1; id <= 5; id++ {
		node := c.nodes[id]
		if node == nil || c.skip[id] {
			continue
		}
		if node.Status().IsLeader {
			return id, true
		}
	}
	return 0, false
}

func (c *seedCluster) waitLeader(timeout time.Duration) (int, error) {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if id, ok := c.leader(); ok {
			return id, nil
		}
		time.Sleep(5 * time.Millisecond)
	}
	return 0, fmt.Errorf("no leader elected within %v", timeout)
}

func (c *seedCluster) put(key, val string, timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	var lastErr error
	for time.Now().Before(deadline) {
		id, ok := c.leader()
		if !ok {
			time.Sleep(8 * time.Millisecond)
			continue
		}
		ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
		err := c.nodes[id].Put(ctx, key, val)
		cancel()
		if err == nil {
			return nil
		}
		lastErr = err
		time.Sleep(10 * time.Millisecond)
	}
	if lastErr == nil {
		lastErr = errors.New("no leader")
	}
	return fmt.Errorf("put %s: %w", key, lastErr)
}

func (c *seedCluster) read(key, want string, timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	var lastErr error
	for time.Now().Before(deadline) {
		id, ok := c.leader()
		if !ok {
			time.Sleep(8 * time.Millisecond)
			continue
		}
		ctx, cancel := context.WithTimeout(context.Background(), 1200*time.Millisecond)
		got, err := c.nodes[id].Read(ctx, key)
		cancel()
		if err == nil {
			if got != want {
				return fmt.Errorf("read %s = %q on leader %d, want %q", key, got, id, want)
			}
			return nil
		}
		lastErr = err
		time.Sleep(8 * time.Millisecond)
	}
	if lastErr == nil {
		lastErr = errors.New("no leader")
	}
	return fmt.Errorf("read %s: %w", key, lastErr)
}

func runChaos(t *testing.T, seed int64, base fault.Fault) error {
	phaseStart := time.Now()
	mark := func(name string) {
		t.Logf("seed %d phase %s: %v", seed, name, time.Since(phaseStart).Round(time.Millisecond))
		phaseStart = time.Now()
	}
	netw, err := fault.New(5, base, seed)
	if err != nil {
		return fmt.Errorf("fault network: %w", err)
	}
	defer netw.Close()
	c := &seedCluster{
		t: t, netw: netw, nodes: make(map[int]*halyard.Node),
		dirs: make(map[int]string), seed: seed,
		skip: make(map[int]bool), closed: make(map[int]bool),
	}
	for i := 1; i <= 5; i++ {
		c.dirs[i] = t.TempDir()
	}
	defer func() {
		for id := range c.nodes {
			c.stopNode(id)
		}
	}()
	for i := 1; i <= 5; i++ {
		if err := c.startNode(i); err != nil {
			return fmt.Errorf("start node %d: %w", i, err)
		}
	}
	mark("start")
	expected := make(map[string]string)
	if _, err := c.waitLeader(6 * time.Second); err != nil {
		return err
	}
	mark("initial-election")
	put := func(key, val string) error {
		if err := c.put(key, val, 8*time.Second); err != nil {
			return err
		}
		expected[key] = val
		return nil
	}
	for i := 0; i < 10; i++ {
		if err := put(fmt.Sprintf("c%d", i), fmt.Sprintf("%d-%d", seed, i)); err != nil {
			return fmt.Errorf("initial write: %w", err)
		}
	}
	if err := c.read("c0", expected["c0"], 6*time.Second); err != nil {
		return err
	}
	mark("initial-writes")

	old, err := c.waitLeader(5 * time.Second)
	if err != nil {
		return err
	}
	netw.Isolate(old)
	c.skip[old] = true
	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	err = c.nodes[old].Put(ctx, "c-must-fail", "x")
	cancel()
	if err == nil {
		return errors.New("isolated old leader acknowledged a write without quorum")
	}
	if _, err := c.waitLeader(6 * time.Second); err != nil {
		return fmt.Errorf("after isolating leader %d: %w", old, err)
	}
	mark("isolation-election")
	for i := 10; i < 16; i++ {
		if err := put(fmt.Sprintf("c%d", i), fmt.Sprintf("%d-%d", seed, i)); err != nil {
			return fmt.Errorf("write during partition: %w", err)
		}
	}
	mark("partition-writes")
	netw.Heal()
	c.skip[old] = false
	// Wait until the healed old leader steps down to the newer term.
	steppedDown := false
	for deadline := time.Now().Add(5 * time.Second); time.Now().Before(deadline); {
		if node := c.nodes[old]; node != nil && !node.Status().IsLeader {
			steppedDown = true
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if !steppedDown {
		return fmt.Errorf("old leader %d did not step down after healing", old)
	}
	mark("heal-stepdown")
	cur, err := c.waitLeader(5 * time.Second)
	if err != nil {
		return err
	}
	for key, val := range expected {
		if err := c.read(key, val, 6*time.Second); err != nil {
			return fmt.Errorf("post-heal read: %w", err)
		}
	}
	mark("post-heal-reads")

	// Crash the current leader, continue on the remaining four, restart it.
	c.stopNode(cur)
	if _, err := c.waitLeader(6 * time.Second); err != nil {
		return fmt.Errorf("after crashing leader %d: %w", cur, err)
	}
	mark("crash-election")
	for i := 16; i < 20; i++ {
		if err := put(fmt.Sprintf("c%d", i), fmt.Sprintf("%d-%d", seed, i)); err != nil {
			return fmt.Errorf("write after crash: %w", err)
		}
	}
	mark("post-crash-writes")
	if err := c.startNode(cur); err != nil {
		return fmt.Errorf("restart node %d: %w", cur, err)
	}
	if err := put("c-final", fmt.Sprintf("%d-final", seed)); err != nil {
		return fmt.Errorf("write after restart: %w", err)
	}
	// Wait until the restarted node has applied up to the current commit index.
	leaderID, ok := c.leader()
	if !ok {
		return errors.New("no leader after restart")
	}
	target := c.nodes[leaderID].Status().CommitIndex
	deadline := time.Now().Add(6 * time.Second)
	for time.Now().Before(deadline) {
		if c.nodes[cur].Status().AppliedIndex >= target {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	stCur := c.nodes[cur].Status()
	t.Logf("seed %d catchup: leader=%d target=%d cur=%+v", seed, leaderID, target, stCur)
	if stCur.AppliedIndex < target {
		for i := 1; i <= 5; i++ {
			t.Logf("seed %d node %d status %+v", seed, i, c.nodes[i].Status())
		}
	}
	mark("catchup-wait")
	for key, val := range expected {
		if err := c.read(key, val, 6*time.Second); err != nil {
			return fmt.Errorf("final read: %w", err)
		}
	}
	mark("final-reads")
	return nil
}
