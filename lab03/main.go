package main

import (
	"flag"
	"fmt"
	"math/big"
	"net"
	"os"
	"strings"
	"time"
)

func main() {
	// Go's flag package accepts both -x and --x, so "--ja" and "-a" both work.
	addr := flag.String("a", "", "IP address to bind to and advertise (required)")
	port := flag.Int("p", 0, "port to listen on (required)")
	joinAddr := flag.String("ja", "", "IP of an existing node to join")
	joinPort := flag.Int("jp", 0, "port of an existing node to join")
	ts := flag.Int("ts", 0, "ms between stabilize calls [1,60000] (required)")
	tff := flag.Int("tff", 0, "ms between fix_fingers calls [1,60000] (required)")
	tcp := flag.Int("tcp", 0, "ms between check_predecessor calls [1,60000] (required)")
	r := flag.Int("r", 0, "number of successors to keep [1,32] (required)")
	idFlag := flag.String("i", "", "node ID in hex (overrides SHA-1 of ip:port)")
	flag.Parse()

	// ---- validate ----
	fail := func(format string, args ...interface{}) {
		fmt.Fprintf(os.Stderr, "error: "+format+"\n", args...)
		flag.Usage()
		os.Exit(1)
	}
	if *addr == "" || *port <= 0 || *port > 65535 {
		fail("-a and -p (1-65535) must be specified")
	}
	if (*joinAddr == "") != (*joinPort == 0) {
		fail("--ja and --jp must be given together")
	}
	for name, v := range map[string]int{"--ts": *ts, "--tff": *tff, "--tcp": *tcp} {
		if v < 1 || v > 60000 {
			fail("%s must be in [1,60000], got %d", name, v)
		}
	}
	if *r < 1 || *r > 32 {
		fail("-r must be in [1,32], got %d", *r)
	}

	address := fmt.Sprintf("%s:%d", *addr, *port)
	id := hashString(address)
	if *idFlag != "" {
		parsed, ok := new(big.Int).SetString(strings.TrimPrefix(*idFlag, "0x"), 16)
		if !ok || parsed.Sign() < 0 {
			fail("-i must be a hexadecimal number, got %q", *idFlag)
		}
		id = parsed.Mod(parsed, hashMod)
	}

	// ---- start listening BEFORE joining: other nodes will call us back ----
	listener, err := net.Listen("tcp", address)
	if err != nil {
		fail("cannot listen on %s: %v", address, err)
	}
	node := NewNode(address, id, *r)
	go node.serve(listener)

	if *joinAddr == "" {
		node.create()
		fmt.Println("created new ring as", node.SelfRef)
	} else {
		existing := NodeRef{Address: fmt.Sprintf("%s:%d", *joinAddr, *joinPort)}
		if err := node.join(existing); err != nil {
			fmt.Fprintln(os.Stderr, "error:", err)
			os.Exit(1)
		}
		fmt.Println("joined ring as", node.SelfRef, "| successor", node.successor())
	}

	// ---- periodic maintenance, one goroutine each ----
	go every(time.Duration(*ts)*time.Millisecond, node.stabilize)
	go every(time.Duration(*tff)*time.Millisecond, node.fixFingers)
	go every(time.Duration(*tcp)*time.Millisecond, node.checkPredecessor)

	node.commandLoop(os.Stdin)
}