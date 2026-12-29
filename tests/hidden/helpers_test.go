package hidden

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	halyard "halyard"
	"halyardtests/fault"
)

const (
	baseElection = 70 * time.Millisecond
	baseHeart    = 8 * time.Millisecond
)

type fixture struct {
	t           *testing.T
	n           int
	netw        *fault.Network
	nodes       map[int]*halyard.Node
	dirs        map[int]string
	applyDelay  time.Duration
	readTimeout time.Duration
	restarts    map[int]int
}

func newFixture(t *testing.T, n int, base fault.Fault, applyDelay, readTimeout time.Duration) *fixture {
	t.Helper()
	netw, err := fault.New(n, base, 424242)
	if err != nil {
		t.Fatalf("fault network: %v", err)
	}
	f := &fixture{
		t: t, n: n, netw: netw,
		nodes:      make(map[int]*halyard.Node),
		dirs:       make(map[int]string),
		applyDelay: applyDelay, readTimeout: readTimeout,
		restarts: make(map[int]int),
	}
	for i := 1; i <= n; i++ {
		f.dirs[i] = t.TempDir()
	}
	t.Cleanup(func() {
		for _, node := range f.nodes {
			_ = node.Close()
		}
		netw.Close()
	})
	return f
}

func (f *fixture) startNode(id int) error {
	if _, ok := f.nodes[id]; ok {
		return nil
	}
	f.restarts[id]++
	node, err := halyard.Start(halyard.Config{
		ID:              id,
		Dir:             f.dirs[id],
		Peers:           f.netw.Peers(id),
		ElectionTimeout: baseElection,
		Heartbeat:       baseHeart,
		ReadTimeout:     f.readTimeout,
		ApplyDelay:      f.applyDelay,
		RandSeed:        int64(100000 + id*31 + f.restarts[id]*977),
	})
	if err != nil {
		return err
	}
	f.nodes[id] = node
	return nil
}

func (f *fixture) startAll() {
	f.t.Helper()
	for i := 1; i <= f.n; i++ {
		if err := f.startNode(i); err != nil {
			f.t.Fatalf("start node %d: %v", i, err)
		}
	}
}

func (f *fixture) stopNode(id int) {
	if node, ok := f.nodes[id]; ok {
		_ = node.Close()
		delete(f.nodes, id)
	}
}

func (f *fixture) stopAll() {
	for id := range f.nodes {
		f.stopNode(id)
	}
}

func (f *fixture) findLeader(exclude ...int) (int, bool) {
	skip := make(map[int]bool, len(exclude))
	for _, id := range exclude {
		skip[id] = true
	}
	for id := 1; id <= f.n; id++ {
		node := f.nodes[id]
		if node == nil || skip[id] {
			continue
		}
		if node.Status().IsLeader {
			return id, true
		}
	}
	return 0, false
}

func (f *fixture) waitLeader(timeout time.Duration, exclude ...int) int {
	f.t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if id, ok := f.findLeader(exclude...); ok {
			return id
		}
		time.Sleep(5 * time.Millisecond)
	}
	f.t.Fatalf("no leader elected within %v", timeout)
	return 0
}

func (f *fixture) putErr(key, value string, timeout time.Duration, exclude ...int) error {
	deadline := time.Now().Add(timeout)
	var lastErr error
	for time.Now().Before(deadline) {
		id, ok := f.findLeader(exclude...)
		if !ok {
			time.Sleep(8 * time.Millisecond)
			continue
		}
		ctx, cancel := context.WithTimeout(context.Background(), 1500*time.Millisecond)
		err := f.nodes[id].Put(ctx, key, value)
		cancel()
		if err == nil {
			return nil
		}
		lastErr = err
		time.Sleep(10 * time.Millisecond)
	}
	if lastErr == nil {
		lastErr = fmt.Errorf("no leader")
	}
	return fmt.Errorf("put %s=%s failed within %v: %w", key, value, timeout, lastErr)
}

func (f *fixture) putLeader(key, value string, timeout time.Duration, exclude ...int) {
	f.t.Helper()
	if err := f.putErr(key, value, timeout, exclude...); err != nil {
		f.t.Fatal(err)
	}
}

func (f *fixture) readLeader(key string, timeout time.Duration) (string, error) {
	var lastErr error
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		id, ok := f.findLeader()
		if !ok {
			time.Sleep(8 * time.Millisecond)
			continue
		}
		ctx, cancel := context.WithTimeout(context.Background(), 900*time.Millisecond)
		v, err := f.nodes[id].Read(ctx, key)
		cancel()
		if err == nil {
			return v, nil
		}
		lastErr = err
		time.Sleep(8 * time.Millisecond)
	}
	return "", fmt.Errorf("read %s: %v", key, lastErr)
}

func (f *fixture) mustRead(key, want string, timeout time.Duration) {
	f.t.Helper()
	got, err := f.readLeader(key, timeout)
	if err != nil {
		f.t.Fatalf("read %s: %v", key, err)
	}
	if got != want {
		f.t.Fatalf("read %s = %q, want %q", key, got, want)
	}
}

func plainNet() fault.Fault { return fault.Fault{} }

func waitUntil(t *testing.T, timeout time.Duration, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatalf("timeout waiting for %s", what)
}

var _ = errors.Is
var _ = sync.WaitGroup{}
