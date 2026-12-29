package engine_test

import (
	"context"
	"fmt"
	"net"
	"testing"
	"time"

	halyard "halyard"
)

func freeAddrs(n int) map[int]string {
	peers := make(map[int]string, n)
	for i := 1; i <= n; i++ {
		ln, err := net.Listen("tcp4", net.JoinHostPort(net.IPv4(127, 0, 0, 1).String(), "0"))
		if err != nil {
			panic(err)
		}
		peers[i] = ln.Addr().String()
		_ = ln.Close()
	}
	return peers
}

func startCluster(t *testing.T, n int) []*halyard.Node {
	t.Helper()
	peers := freeAddrs(n)
	nodes := make([]*halyard.Node, 0, n)
	for i := 1; i <= n; i++ {
		node, err := halyard.Start(halyard.Config{
			ID:              i,
			Dir:             t.TempDir(),
			Peers:           peers,
			ElectionTimeout: 60 * time.Millisecond,
			ReadTimeout:     250 * time.Millisecond,
			RandSeed:        int64(1000 + i),
		})
		if err != nil {
			t.Fatalf("start node %d: %v", i, err)
		}
		nodes = append(nodes, node)
	}
	t.Cleanup(func() {
		for _, node := range nodes {
			_ = node.Close()
		}
	})
	return nodes
}

func waitLeader(t *testing.T, nodes []*halyard.Node) *halyard.Node {
	t.Helper()
	deadline := time.Now().Add(4 * time.Second)
	for time.Now().Before(deadline) {
		for _, node := range nodes {
			st := node.Status()
			if st.IsLeader && st.CommitIndex >= st.LastIndex && st.AppliedIndex >= st.CommitIndex {
				return node
			}
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("no ready leader elected")
	return nil
}

func TestSmokeWriteRead(t *testing.T) {
	nodes := startCluster(t, 3)
	leader := waitLeader(t, nodes)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	for i := 0; i < 5; i++ {
		key := fmt.Sprintf("k%d", i)
		if err := leader.Put(ctx, key, fmt.Sprintf("v%d", i)); err != nil {
			t.Fatalf("put %s: %v", key, err)
		}
	}
	for i := 0; i < 5; i++ {
		key := fmt.Sprintf("k%d", i)
		got, err := leader.Read(ctx, key)
		if err != nil {
			t.Fatalf("read %s: %v", key, err)
		}
		if want := fmt.Sprintf("v%d", i); got != want {
			t.Fatalf("read %s = %q, want %q", key, got, want)
		}
	}
	for _, node := range nodes {
		if node == leader {
			continue
		}
		if err := node.Put(ctx, "x", "y"); err != halyard.ErrNotLeader {
			t.Fatalf("follower put error = %v, want ErrNotLeader", err)
		}
		if _, err := node.Read(ctx, "k0"); err != halyard.ErrNotLeader {
			t.Fatalf("follower read error = %v, want ErrNotLeader", err)
		}
	}
}
