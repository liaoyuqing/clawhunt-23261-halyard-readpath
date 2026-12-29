// Command halyard runs one Halyard replica as a standalone process.
package main

import (
	"flag"
	"fmt"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	halyard "halyard"
)

func parsePeers(s string) (map[int]string, error) {
	peers := make(map[int]string)
	for _, part := range strings.Split(s, ",") {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		kv := strings.SplitN(part, "=", 2)
		if len(kv) != 2 {
			return nil, fmt.Errorf("bad peer %q", part)
		}
		id, err := strconv.Atoi(strings.TrimSpace(kv[0]))
		if err != nil {
			return nil, err
		}
		peers[id] = strings.TrimSpace(kv[1])
	}
	return peers, nil
}

func main() {
	id := flag.Int("id", 0, "node id")
	dir := flag.String("dir", "", "data directory")
	peersFlag := flag.String("peers", "", "comma separated id=host:port list")
	election := flag.Int("election", 150, "base election timeout in ms")
	heartbeat := flag.Int("heartbeat", 10, "heartbeat interval in ms")
	readTimeout := flag.Int("read-timeout", 400, "read timeout in ms")
	applyDelay := flag.Int("apply-delay", 0, "per-entry apply delay in ms")
	flag.Parse()
	if *id == 0 || *dir == "" || *peersFlag == "" {
		fmt.Fprintln(os.Stderr, "usage: halyard -id N -dir DIR -peers 1=a:1,2=a:2,...")
		os.Exit(2)
	}
	peers, err := parsePeers(*peersFlag)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(2)
	}
	node, err := halyard.Start(halyard.Config{
		ID:              *id,
		Dir:             *dir,
		Peers:           peers,
		ElectionTimeout: time.Duration(*election) * time.Millisecond,
		Heartbeat:       time.Duration(*heartbeat) * time.Millisecond,
		ReadTimeout:     time.Duration(*readTimeout) * time.Millisecond,
		ApplyDelay:      time.Duration(*applyDelay) * time.Millisecond,
	})
	if err != nil {
		fmt.Fprintln(os.Stderr, "start:", err)
		os.Exit(1)
	}
	fmt.Fprintf(os.Stdout, "halyard node %d listening on %s\n", *id, peers[*id])
	sig := make(chan os.Signal, 1)
	signal.Notify(sig, syscall.SIGINT, syscall.SIGTERM)
	<-sig
	_ = node.Close()
}
