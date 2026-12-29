// Command bench measures the Halyard linearizable read workload for a starter
// and a candidate node binary. It starts five real node processes per round,
// preloads 4096 keys, runs 24000 fixed-seed reads at 16-way concurrency, and
// reports throughput, p99 latency and heap allocation per read.
package main

import (
	"encoding/csv"
	"encoding/json"
	"flag"
	"fmt"
	"math"
	"math/rand"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"halyard/wire"
)

type benchSummary struct {
	Version        string      `json:"version"`
	Seed           int64       `json:"seed"`
	Keys           int         `json:"keys"`
	Reads          int         `json:"reads"`
	Clients        int         `json:"clients"`
	Warmup         int         `json:"warmup"`
	Rounds         int         `json:"rounds"`
	Starter        implSummary `json:"starter"`
	Candidate      implSummary `json:"candidate"`
	ThroughputGain float64     `json:"throughput_gain"`
	P99Ratio       float64     `json:"p99_ratio"`
	AllocRatio     float64     `json:"alloc_ratio"`
	Gates          benchGates  `json:"gates"`
	Pass           bool        `json:"pass"`
}

type implSummary struct {
	Rounds           int     `json:"rounds"`
	MedianThroughput float64 `json:"median_throughput_rps"`
	MedianP99US      float64 `json:"median_p99_us"`
	MedianAlloc      float64 `json:"median_alloc_bytes_per_read"`
	MaxAlloc         float64 `json:"max_alloc_bytes_per_read"`
	TotalReads       int     `json:"total_reads"`
	Errors           int     `json:"errors"`
}

type benchGates struct {
	Throughput bool `json:"throughput_ge_6x"`
	P99        bool `json:"p99_le_0_30x"`
	Alloc      bool `json:"alloc_le_0_45x"`
}

type roundRow struct {
	Impl       string  `json:"impl"`
	Phase      string  `json:"phase"`
	Round      int     `json:"round"`
	Order      int     `json:"order"`
	Reads      int     `json:"reads"`
	Errors     int     `json:"errors"`
	TotalMs    float64 `json:"total_ms"`
	Throughput float64 `json:"throughput_rps"`
	P99US      float64 `json:"p99_us"`
	AllocB     float64 `json:"alloc_bytes_per_read"`
	LeaderID   int     `json:"leader_id"`
}

type procCluster struct {
	cmds   []*exec.Cmd
	dirs   []string
	outs   []*strings.Builder
	peers  map[int]string
	leader string
	stop   bool
}

type client struct {
	conn net.Conn
}

func dial(addr string, timeout time.Duration) (*client, error) {
	conn, err := net.DialTimeout("tcp", addr, timeout)
	if err != nil {
		return nil, err
	}
	return &client{conn: conn}, nil
}

func (c *client) close() {
	if c != nil && c.conn != nil {
		_ = c.conn.Close()
	}
}

func (c *client) call(req wire.ClientRequest) (wire.ClientResponse, error) {
	var resp wire.ClientResponse
	b, err := json.Marshal(req)
	if err != nil {
		return resp, err
	}
	if err := wire.WriteFrame(c.conn, b); err != nil {
		return resp, err
	}
	rb, err := wire.ReadFrame(c.conn)
	if err != nil {
		return resp, err
	}
	if err := json.Unmarshal(rb, &resp); err != nil {
		return resp, err
	}
	return resp, nil
}

func freePort() (string, error) {
	ln, err := net.Listen("tcp4", net.JoinHostPort(net.IPv4(127, 0, 0, 1).String(), "0"))
	if err != nil {
		return "", err
	}
	addr := ln.Addr().String()
	_ = ln.Close()
	return addr, nil
}

func startCluster(nodeBin string, electionMS, heartbeatMS int) (*procCluster, error) {
	pc := &procCluster{peers: make(map[int]string)}
	for i := 1; i <= 5; i++ {
		addr, err := freePort()
		if err != nil {
			pc.kill()
			return nil, err
		}
		pc.peers[i] = addr
	}
	parts := make([]string, 0, 5)
	for i := 1; i <= 5; i++ {
		parts = append(parts, fmt.Sprintf("%d=%s", i, pc.peers[i]))
	}
	peersArg := strings.Join(parts, ",")
	base, err := os.MkdirTemp("", "halyard-bench-")
	if err != nil {
		return nil, err
	}
	for i := 1; i <= 5; i++ {
		dir := filepath.Join(base, fmt.Sprintf("n%d", i))
		if err := os.MkdirAll(dir, 0o755); err != nil {
			pc.kill()
			return nil, err
		}
		var out strings.Builder
		cmd := exec.Command(nodeBin,
			"-id", strconv.Itoa(i),
			"-dir", dir,
			"-peers", peersArg,
			"-election", strconv.Itoa(electionMS),
			"-heartbeat", strconv.Itoa(heartbeatMS),
		)
		cmd.Env = append(os.Environ(), "GOMAXPROCS=4")
		cmd.Stdout = &out
		cmd.Stderr = &out
		if err := cmd.Start(); err != nil {
			pc.kill()
			return nil, fmt.Errorf("start node %d: %w", i, err)
		}
		pc.cmds = append(pc.cmds, cmd)
		pc.dirs = append(pc.dirs, dir)
		pc.outs = append(pc.outs, &out)
	}
	pc.dirs = append(pc.dirs, base)
	return pc, nil
}

func (pc *procCluster) kill() {
	for _, cmd := range pc.cmds {
		if cmd.Process != nil {
			_ = cmd.Process.Kill()
		}
	}
	for _, cmd := range pc.cmds {
		_ = cmd.Wait()
	}
	for i := len(pc.dirs) - 1; i >= 0; i-- {
		if pc.dirs[i] != "" {
			_ = os.RemoveAll(pc.dirs[i])
		}
	}
}

func (pc *procCluster) logs() string {
	var sb strings.Builder
	for i, o := range pc.outs {
		if o != nil && o.Len() > 0 {
			fmt.Fprintf(&sb, "--- node %d ---\n%s\n", i+1, o.String())
		}
	}
	return sb.String()
}

func (pc *procCluster) status(id int, timeout time.Duration) (wire.NodeStatus, error) {
	c, err := dial(pc.peers[id], timeout)
	if err != nil {
		return wire.NodeStatus{}, err
	}
	defer c.close()
	resp, err := c.call(wire.ClientRequest{Op: "status", TimeoutMS: int(timeout / time.Millisecond)})
	if err != nil || !resp.OK || resp.Status == nil {
		return wire.NodeStatus{}, fmt.Errorf("status node %d: err=%v resp=%+v", id, err, resp)
	}
	return *resp.Status, nil
}

func (pc *procCluster) waitReady(timeout time.Duration) (int, string, error) {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		for id := 1; id <= 5; id++ {
			st, err := pc.status(id, 250*time.Millisecond)
			if err != nil {
				continue
			}
			if !st.IsLeader || st.CommitIndex < st.LastIndex || st.AppliedIndex < st.CommitIndex {
				continue
			}
			c, err := dial(pc.peers[id], 250*time.Millisecond)
			if err != nil {
				continue
			}
			resp, err := c.call(wire.ClientRequest{Op: "read", Key: "__ready__", TimeoutMS: 1500})
			c.close()
			if err == nil && resp.OK {
				return id, pc.peers[id], nil
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
	return 0, "", fmt.Errorf("cluster not ready within %v\n%s", timeout, pc.logs())
}

// findLeader returns a node that currently reports itself as a stable leader
// (its log fully committed and applied). It lets setup code recover from a
// leadership change while the storage is under heavy fsync load.
func (pc *procCluster) findLeader(timeout time.Duration) (int, string, error) {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		for id := 1; id <= 5; id++ {
			st, err := pc.status(id, 250*time.Millisecond)
			if err != nil {
				continue
			}
			if !st.IsLeader || st.CommitIndex < st.LastIndex || st.AppliedIndex < st.CommitIndex {
				continue
			}
			return id, pc.peers[id], nil
		}
		time.Sleep(20 * time.Millisecond)
	}
	return 0, "", fmt.Errorf("no stable leader within %v", timeout)
}

func keyName(i int) string  { return fmt.Sprintf("k%04d", i) }
func keyValue(i int) string { return fmt.Sprintf("v%04d", i) }

// preload writes the fixed key set before a measured round. These writes are
// setup, not measurement: when a transient not-leader response or a broken
// connection shows that leadership moved under IO pressure, the worker
// re-discovers the stable leader and retries the same key.
func preload(pc *procCluster, leaderAddr string, keys, workers int) error {
	jobs := make(chan int, keys)
	for i := 0; i < keys; i++ {
		jobs <- i
	}
	close(jobs)
	var leaderMu sync.Mutex
	curLeader := leaderAddr
	refresh := func(stale string) (string, error) {
		leaderMu.Lock()
		defer leaderMu.Unlock()
		if curLeader != stale {
			return curLeader, nil
		}
		_, addr, err := pc.waitReady(5 * time.Second)
		if err != nil {
			return "", err
		}
		curLeader = addr
		return addr, nil
	}
	var wg sync.WaitGroup
	var fail atomic.Value
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			addr := leaderAddr
			var c *client
			defer func() { c.close() }()
			for i := range jobs {
				if fail.Load() != nil {
					return
				}
				var resp wire.ClientResponse
				var err error
				done := false
				for attempt := 0; attempt < 8; attempt++ {
					if c == nil {
						if cc, derr := dial(addr, time.Second); derr != nil {
							err = derr
						} else {
							c = cc
						}
					}
					if c != nil {
						resp, err = c.call(wire.ClientRequest{Op: "put", Key: keyName(i), Value: keyValue(i), TimeoutMS: 10000})
						if err == nil && resp.OK {
							done = true
							break
						}
						c.close()
						c = nil
					}
					if fail.Load() != nil {
						return
					}
					time.Sleep(time.Duration(100+attempt*100) * time.Millisecond)
					if fresh, ferr := refresh(addr); ferr == nil {
						addr = fresh
					}
				}
				if !done {
					fail.Store(fmt.Errorf("put %s: err=%v resp=%+v", keyName(i), err, resp))
					return
				}
			}
		}()
	}
	wg.Wait()
	if v := fail.Load(); v != nil {
		return v.(error)
	}
	return nil
}

func readMem(leaderAddr string) (uint64, error) {
	c, err := dial(leaderAddr, time.Second)
	if err != nil {
		return 0, err
	}
	defer c.close()
	resp, err := c.call(wire.ClientRequest{Op: "memstats"})
	if err != nil || !resp.OK {
		return 0, fmt.Errorf("memstats: err=%v resp=%+v", err, resp)
	}
	return resp.TotalAlloc, nil
}

type workloadResult struct {
	Reads      int
	Errors     int
	TotalMs    float64
	Throughput float64
	P99US      float64
	AllocB     float64
	LeaderID   int
	ErrMsg     string
}

func runWorkload(leaderID int, leaderAddr string, keys, reads, clients int, keysSeq []int) workloadResult {
	res := workloadResult{Reads: reads, LeaderID: leaderID}
	before, err := readMem(leaderAddr)
	if err != nil {
		res.ErrMsg = err.Error()
		return res
	}
	lat := make([]int64, reads)
	okFlags := make([]bool, reads)
	var next atomic.Int64
	var errCount atomic.Int64
	var firstErr atomic.Value
	start := time.Now()
	var wg sync.WaitGroup
	for w := 0; w < clients; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			c, err := dial(leaderAddr, time.Second)
			if err != nil {
				firstErr.Store(err)
				errCount.Add(int64(reads))
				return
			}
			defer c.close()
			for {
				i := int(next.Add(1) - 1)
				if i >= reads {
					return
				}
				k := keysSeq[i]
				t0 := time.Now()
				resp, err := c.call(wire.ClientRequest{Op: "read", Key: keyName(k), TimeoutMS: 3000})
				el := time.Since(t0)
				lat[i] = el.Microseconds()
				if err != nil || !resp.OK || resp.Value != keyValue(k) {
					errCount.Add(1)
					if firstErr.Load() == nil {
						firstErr.Store(fmt.Errorf("read %s: err=%v resp=%+v want=%s", keyName(k), err, resp, keyValue(k)))
					}
					continue
				}
				okFlags[i] = true
			}
		}()
	}
	wg.Wait()
	elapsed := time.Since(start)
	after, err := readMem(leaderAddr)
	if err != nil {
		res.ErrMsg = err.Error()
		return res
	}
	res.Errors = int(errCount.Load())
	if v := firstErr.Load(); v != nil {
		res.ErrMsg = v.(error).Error()
	}
	okLat := make([]int64, 0, reads)
	for i := 0; i < reads; i++ {
		if okFlags[i] {
			okLat = append(okLat, lat[i])
		}
	}
	sort.Slice(okLat, func(i, j int) bool { return okLat[i] < okLat[j] })
	if len(okLat) > 0 {
		idx := int(math.Ceil(0.99*float64(len(okLat)))) - 1
		if idx < 0 {
			idx = 0
		}
		res.P99US = float64(okLat[idx])
	}
	res.TotalMs = float64(elapsed.Microseconds()) / 1000.0
	if elapsed > 0 {
		res.Throughput = float64(reads) / elapsed.Seconds()
	}
	if after >= before {
		res.AllocB = float64(after-before) / float64(reads)
	}
	return res
}

// runRound runs one benchmark round. If the round is disturbed by a
// leadership change or a transient I/O stall, the whole round is retried on a
// fresh five-node cluster so that measured rounds stay clean.
func runRound(nodeBin, impl, phase string, round, order int, keys, reads, clients, keysPerRound int, seed int64, electionMS int) (roundRow, error) {
	const attempts = 3
	var lastErr error
	for attempt := 1; attempt <= attempts; attempt++ {
		row, err := runRoundOnce(nodeBin, impl, phase, round, order, keys, reads, clients, keysPerRound, seed, electionMS)
		if err == nil {
			return row, nil
		}
		lastErr = err
		if attempt < attempts {
			fmt.Fprintf(os.Stderr, "round disturbed, retrying impl=%s phase=%s round=%d attempt=%d: %v\n", impl, phase, round, attempt, err)
		}
	}
	return roundRow{}, fmt.Errorf("%s %s round %d failed after %d attempts: %w", impl, phase, round, attempts, lastErr)
}

func runRoundOnce(nodeBin, impl, phase string, round, order int, keys, reads, clients, keysPerRound int, seed int64, electionMS int) (roundRow, error) {
	pc, err := startCluster(nodeBin, electionMS, 10)
	if err != nil {
		return roundRow{}, err
	}
	defer pc.kill()
	leaderID, leaderAddr, err := pc.waitReady(15 * time.Second)
	if err != nil {
		return roundRow{}, fmt.Errorf("%s %s round %d: %w", impl, phase, round, err)
	}
	if err := preload(pc, leaderAddr, keys, 16); err != nil {
		return roundRow{}, fmt.Errorf("%s %s round %d preload: %w\n%s", impl, phase, round, err, pc.logs())
	}
	rng := rand.New(rand.NewSource(seed + int64(round)*1000003))
	seq := make([]int, reads)
	for i := range seq {
		seq[i] = rng.Intn(keys)
	}
	_ = keysPerRound
	res := runWorkload(leaderID, leaderAddr, keys, reads, clients, seq)
	if res.ErrMsg != "" || res.Errors > 0 {
		return roundRow{}, fmt.Errorf("%s %s round %d: %d errors, first: %s\n%s", impl, phase, round, res.Errors, res.ErrMsg, pc.logs())
	}
	return roundRow{
		Impl: impl, Phase: phase, Round: round, Order: order,
		Reads: res.Reads, Errors: res.Errors, TotalMs: res.TotalMs,
		Throughput: res.Throughput, P99US: res.P99US, AllocB: res.AllocB, LeaderID: res.LeaderID,
	}, nil
}

func median(vals []float64) float64 {
	if len(vals) == 0 {
		return 0
	}
	s := append([]float64(nil), vals...)
	sort.Float64s(s)
	n := len(s)
	if n%2 == 1 {
		return s[n/2]
	}
	return (s[n/2-1] + s[n/2]) / 2
}

func summarize(rows []roundRow, impl string) implSummary {
	var tp, p99, al []float64
	s := implSummary{}
	for _, r := range rows {
		if r.Impl != impl || r.Phase != "measure" {
			continue
		}
		s.Rounds++
		s.TotalReads += r.Reads
		s.Errors += r.Errors
		tp = append(tp, r.Throughput)
		p99 = append(p99, r.P99US)
		al = append(al, r.AllocB)
		if r.AllocB > s.MaxAlloc {
			s.MaxAlloc = r.AllocB
		}
	}
	s.MedianThroughput = median(tp)
	s.MedianP99US = median(p99)
	s.MedianAlloc = median(al)
	return s
}

func main() {
	starterBin := flag.String("starter-node", "", "path to the starter node binary")
	candBin := flag.String("cand-node", "", "path to the candidate node binary")
	keys := flag.Int("keys", 4096, "preloaded key count")
	reads := flag.Int("reads", 24000, "reads per round")
	clients := flag.Int("clients", 16, "concurrent read clients")
	warmup := flag.Int("warmup", 2, "warmup rounds per implementation")
	rounds := flag.Int("rounds", 7, "measured rounds per implementation")
	seed := flag.Int64("seed", 20261230, "fixed workload seed")
	jsonOut := flag.String("json", "", "write summary JSON here")
	csvOut := flag.String("csv", "", "write per-round CSV here")
	electionMS := flag.Int("election-ms", 2500, "base election timeout passed to nodes (2.5s leaves headroom for fsync spikes under CPU or IO pressure)")
	flag.Parse()
	if *starterBin == "" || *candBin == "" {
		fmt.Fprintln(os.Stderr, "-starter-node and -cand-node are required")
		os.Exit(2)
	}
	var rows []roundRow
	order := 0
	run := func(impl, bin, phase string, round int) error {
		order++
		row, err := runRound(bin, impl, phase, round, order, *keys, *reads, *clients, *keys, *seed, *electionMS)
		if err != nil {
			return err
		}
		rows = append(rows, row)
		fmt.Printf("round impl=%s phase=%s round=%d order=%d reads=%d total_ms=%.1f throughput=%.1f p99_us=%.1f alloc_b=%.1f leader=%d\n",
			row.Impl, row.Phase, row.Round, row.Order, row.Reads, row.TotalMs, row.Throughput, row.P99US, row.AllocB, row.LeaderID)
		return nil
	}
	for w := 0; w < *warmup; w++ {
		if err := run("starter", *starterBin, "warmup", w+1); err != nil {
			fmt.Fprintln(os.Stderr, "warmup error:", err)
			os.Exit(1)
		}
		if err := run("candidate", *candBin, "warmup", w+1); err != nil {
			fmt.Fprintln(os.Stderr, "warmup error:", err)
			os.Exit(1)
		}
	}
	for r := 0; r < *rounds; r++ {
		firstStarter := r%2 == 0
		if firstStarter {
			if err := run("starter", *starterBin, "measure", r+1); err != nil {
				fmt.Fprintln(os.Stderr, "measure error:", err)
				os.Exit(1)
			}
			if err := run("candidate", *candBin, "measure", r+1); err != nil {
				fmt.Fprintln(os.Stderr, "measure error:", err)
				os.Exit(1)
			}
		} else {
			if err := run("candidate", *candBin, "measure", r+1); err != nil {
				fmt.Fprintln(os.Stderr, "measure error:", err)
				os.Exit(1)
			}
			if err := run("starter", *starterBin, "measure", r+1); err != nil {
				fmt.Fprintln(os.Stderr, "measure error:", err)
				os.Exit(1)
			}
		}
	}
	sum := benchSummary{
		Version: "1.0", Seed: *seed, Keys: *keys, Reads: *reads, Clients: *clients,
		Warmup: *warmup, Rounds: *rounds,
		Starter:   summarize(rows, "starter"),
		Candidate: summarize(rows, "candidate"),
	}
	if sum.Starter.MedianThroughput > 0 {
		sum.ThroughputGain = sum.Candidate.MedianThroughput / sum.Starter.MedianThroughput
	}
	if sum.Starter.MedianP99US > 0 {
		sum.P99Ratio = sum.Candidate.MedianP99US / sum.Starter.MedianP99US
	}
	if sum.Starter.MedianAlloc > 0 {
		sum.AllocRatio = sum.Candidate.MedianAlloc / sum.Starter.MedianAlloc
	}
	sum.Gates = benchGates{
		Throughput: sum.ThroughputGain >= 6.0,
		P99:        sum.P99Ratio <= 0.30 && sum.P99Ratio > 0,
		Alloc:      sum.AllocRatio <= 0.45 && sum.AllocRatio > 0,
	}
	sum.Pass = sum.Gates.Throughput && sum.Gates.P99 && sum.Gates.Alloc && sum.Starter.Errors == 0 && sum.Candidate.Errors == 0
	fmt.Printf("SUMMARY starter_rps=%.1f cand_rps=%.1f gain=%.3f starter_p99_us=%.1f cand_p99_us=%.1f ratio=%.4f starter_alloc=%.1f cand_alloc=%.1f ratio=%.4f pass=%v\n",
		sum.Starter.MedianThroughput, sum.Candidate.MedianThroughput, sum.ThroughputGain,
		sum.Starter.MedianP99US, sum.Candidate.MedianP99US, sum.P99Ratio,
		sum.Starter.MedianAlloc, sum.Candidate.MedianAlloc, sum.AllocRatio, sum.Pass)
	if *csvOut != "" {
		if err := os.MkdirAll(filepath.Dir(*csvOut), 0o755); err != nil {
			fmt.Fprintln(os.Stderr, "csv dir:", err)
			os.Exit(1)
		}
		f, err := os.Create(*csvOut)
		if err != nil {
			fmt.Fprintln(os.Stderr, "csv:", err)
			os.Exit(1)
		}
		w := csv.NewWriter(f)
		_ = w.Write([]string{"impl", "phase", "round", "order", "reads", "errors", "total_ms", "throughput_rps", "p99_us", "alloc_bytes_per_read", "leader_id", "seed"})
		for _, r := range rows {
			_ = w.Write([]string{r.Impl, r.Phase, strconv.Itoa(r.Round), strconv.Itoa(r.Order), strconv.Itoa(r.Reads), strconv.Itoa(r.Errors),
				fmt.Sprintf("%.3f", r.TotalMs), fmt.Sprintf("%.3f", r.Throughput), fmt.Sprintf("%.3f", r.P99US), fmt.Sprintf("%.3f", r.AllocB), strconv.Itoa(r.LeaderID), strconv.FormatInt(*seed, 10)})
		}
		w.Flush()
		if err := w.Error(); err != nil {
			fmt.Fprintln(os.Stderr, "csv write:", err)
			os.Exit(1)
		}
		_ = f.Close()
	}
	if *jsonOut != "" {
		if err := os.MkdirAll(filepath.Dir(*jsonOut), 0o755); err != nil {
			fmt.Fprintln(os.Stderr, "json dir:", err)
			os.Exit(1)
		}
		b, _ := json.MarshalIndent(sum, "", "  ")
		if err := os.WriteFile(*jsonOut, append(b, '\n'), 0o644); err != nil {
			fmt.Fprintln(os.Stderr, "json:", err)
			os.Exit(1)
		}
	}
}
