// Package fault provides loopback TCP proxies that inject deterministic-seed
// latency, reordering, duplication, drops and partitions between Halyard nodes.
// Every node i dials a separate proxy address for each peer j, so a test can
// control each directed link independently. Frames are forwarded intact using
// the frozen wire framing; message contents are never modified.
package fault

import (
	"bytes"
	"errors"
	"math/rand"
	"net"
	"strconv"
	"sync"
	"time"

	"halyard/wire"
)

// Fault describes the impairment applied to one directed link.
type Fault struct {
	Blocked    bool
	Latency    time.Duration
	Jitter     time.Duration
	Drop       int  // permille
	Dup        int  // permille
	Reorder    int  // permille
	DropAppend bool // drop AppendEntries request frames only
}

// Network owns n real node addresses and n*(n-1) directed proxy links.
type Network struct {
	n     int
	addrs map[int]string
	links map[[2]int]*link
	mu    sync.Mutex
	dead  bool
}

type link struct {
	from, to     int
	addr, target string
	ln           net.Listener
	mu           sync.Mutex
	fault        Fault
	rng          *rand.Rand
	conns        map[net.Conn]struct{}
	closed       bool
}

// freeAddr reserves a loopback port from a fixed pool below the OS ephemeral
// range. Keeping clear of ephemeral ports stops later listeners created on
// port 0 (the fault proxies) from being handed the same port after the probe
// listener closes but before a node binds it.
func freeAddr() (string, error) {
	host := net.IPv4(127, 0, 0, 1).String()
	for attempt := 0; attempt < 400; attempt++ {
		port := 20000 + rand.Intn(10000)
		ln, err := net.Listen("tcp4", net.JoinHostPort(host, strconv.Itoa(port)))
		if err != nil {
			continue
		}
		addr := ln.Addr().String()
		_ = ln.Close()
		return addr, nil
	}
	return "", errors.New("fault: no free loopback port in 20000-29999")
}

// New creates a network for nodes 1..n. base is installed on every link and
// seed makes the impairment choices reproducible.
func New(n int, base Fault, seed int64) (*Network, error) {
	nw := &Network{n: n, addrs: make(map[int]string, n), links: make(map[[2]int]*link)}
	used := make(map[string]bool, n)
	for i := 1; i <= n; i++ {
		for {
			addr, err := freeAddr()
			if err != nil {
				return nil, err
			}
			if used[addr] {
				continue
			}
			used[addr] = true
			nw.addrs[i] = addr
			break
		}
	}
	for i := 1; i <= n; i++ {
		for j := 1; j <= n; j++ {
			if i == j {
				continue
			}
			ln, err := net.Listen("tcp4", net.JoinHostPort(net.IPv4(127, 0, 0, 1).String(), "0"))
			if err != nil {
				nw.Close()
				return nil, err
			}
			l := &link{
				from: i, to: j,
				addr:   ln.Addr().String(),
				target: nw.addrs[j],
				ln:     ln,
				fault:  base,
				rng:    rand.New(rand.NewSource(seed + int64(i*97+j*7919))),
				conns:  make(map[net.Conn]struct{}),
			}
			nw.links[[2]int{i, j}] = l
			go l.acceptLoop()
		}
	}
	return nw, nil
}

// Addr returns the real listen address of node id.
func (nw *Network) Addr(id int) string { return nw.addrs[id] }

// Peers returns the peers map a node with id must use: the real address for
// itself and the outgoing proxy address for every other node.
func (nw *Network) Peers(id int) map[int]string {
	peers := make(map[int]string, nw.n)
	for j := 1; j <= nw.n; j++ {
		if j == id {
			peers[j] = nw.addrs[j]
			continue
		}
		peers[j] = nw.links[[2]int{id, j}].addr
	}
	return peers
}

// SetLink replaces the fault profile of one directed link.
func (nw *Network) SetLink(from, to int, f Fault) {
	if l := nw.links[[2]int{from, to}]; l != nil {
		l.mu.Lock()
		l.fault = f
		l.mu.Unlock()
	}
}

// SetBlocked toggles only the Blocked flag of one directed link.
func (nw *Network) SetBlocked(from, to int, blocked bool) {
	if l := nw.links[[2]int{from, to}]; l != nil {
		l.mu.Lock()
		l.fault.Blocked = blocked
		l.mu.Unlock()
	}
}

// Isolate drops all request frames entering or leaving node id.
func (nw *Network) Isolate(id int) {
	for j := 1; j <= nw.n; j++ {
		if j == id {
			continue
		}
		nw.SetBlocked(id, j, true)
		nw.SetBlocked(j, id, true)
	}
}

// Heal clears every Blocked flag while keeping latency and loss settings.
func (nw *Network) Heal() {
	for _, l := range nw.links {
		l.mu.Lock()
		l.fault.Blocked = false
		l.mu.Unlock()
	}
}

// Close stops all proxies and closes their connections.
func (nw *Network) Close() {
	nw.mu.Lock()
	if nw.dead {
		nw.mu.Unlock()
		return
	}
	nw.dead = true
	nw.mu.Unlock()
	for _, l := range nw.links {
		l.close()
	}
}

func (l *link) close() {
	l.mu.Lock()
	if l.closed {
		l.mu.Unlock()
		return
	}
	l.closed = true
	_ = l.ln.Close()
	for c := range l.conns {
		_ = c.Close()
	}
	l.conns = map[net.Conn]struct{}{}
	l.mu.Unlock()
}

func (l *link) acceptLoop() {
	for {
		c, err := l.ln.Accept()
		if err != nil {
			return
		}
		go l.handle(c)
	}
}

func (l *link) track(c net.Conn, add bool) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		return false
	}
	if add {
		l.conns[c] = struct{}{}
	} else {
		delete(l.conns, c)
	}
	return true
}

func (l *link) getFault() Fault {
	l.mu.Lock()
	f := l.fault
	l.mu.Unlock()
	return f
}

func (l *link) roll(n int) int {
	if n <= 0 {
		return 0
	}
	l.mu.Lock()
	v := l.rng.Intn(n)
	l.mu.Unlock()
	return v
}

func (l *link) jitter(d time.Duration) time.Duration {
	if d <= 0 {
		return 0
	}
	return time.Duration(l.roll(int(d) + 1))
}

func (l *link) handle(c net.Conn) {
	if !l.track(c, true) {
		_ = c.Close()
		return
	}
	defer func() {
		l.track(c, false)
		_ = c.Close()
	}()
	s, err := net.DialTimeout("tcp", l.target, 400*time.Millisecond)
	if err != nil {
		return
	}
	if !l.track(s, true) {
		_ = s.Close()
		return
	}
	defer func() {
		l.track(s, false)
		_ = s.Close()
	}()
	var wg sync.WaitGroup
	wg.Add(2)
	go func() { defer wg.Done(); l.pipe(c, s) }()
	go func() { defer wg.Done(); l.pipe(s, c) }()
	wg.Wait()
}

func (l *link) pipe(src, dst net.Conn) {
	var wmu sync.Mutex
	write := func(frame []byte) error {
		wmu.Lock()
		defer wmu.Unlock()
		return wire.WriteFrame(dst, frame)
	}
	for {
		frame, err := wire.ReadFrame(src)
		if err != nil {
			return
		}
		f := l.getFault()
		if f.Blocked {
			continue
		}
		if f.Drop > 0 && l.roll(1000) < f.Drop {
			continue
		}
		if f.DropAppend && bytes.Contains(frame, []byte(`"t":"append"`)) {
			continue
		}
		delay := f.Latency + l.jitter(f.Jitter)
		dup := f.Dup > 0 && l.roll(1000) < f.Dup
		reorder := f.Reorder > 0 && l.roll(1000) < f.Reorder
		payload := frame
		if reorder {
			go func() {
				time.Sleep(delay + l.jitter(f.Jitter))
				_ = write(payload)
				if dup {
					time.Sleep(time.Duration(l.roll(1500)) * time.Microsecond)
					_ = write(payload)
				}
			}()
			continue
		}
		if delay > 0 {
			time.Sleep(delay)
		}
		if err := write(payload); err != nil {
			return
		}
		if dup {
			time.Sleep(time.Duration(200+l.roll(800)) * time.Microsecond)
			if err := write(payload); err != nil {
				return
			}
		}
	}
}
