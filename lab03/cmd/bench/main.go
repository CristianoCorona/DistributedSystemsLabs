// Command bench compares how many steps a lookup takes in Chord and in the
// Chord + Kademlia hybrid.
//
// For each ring size N and each implementation it starts a ring of N nodes
// inside this process (each node has its own RPC server on its own localhost
// port, so every message still goes through TCP and net/rpc exactly as
// between separate clients), waits until the ring is stable, then runs
// lookups for random keys from random nodes and checks every answer against
// the true owner.
//
// Implementations:
//
//	chord      the chord package (finger table, iterative lookup)
//	kad-plain  the hybrid with the plain two-phase lookup (--improve=false)
//	kad        the hybrid with the improvements, piggyback first (the default)
//
// What is measured, per lookup:
//
//   - hops: sequential round trips. For Chord, one per node asked. For the
//     hybrid, one per Kademlia round (the alpha queries of a round go out in
//     parallel, so they cost one round trip) plus one per linear step;
//   - linear steps: the hybrid's walk on the ring after the Kademlia phase;
//   - latency, with an artificial delay per RPC (-latency, 20 ms by default)
//     so that it reflects the round trips and not the speed of localhost.
//
// Example: go run ./cmd/bench -sizes 16,64 -lookups 200 -out /tmp/bench
package main

import (
	"flag"
	"fmt"
	"io"
	"log"
	"math/big"
	"math/rand"
	"net"
	"net/rpc"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/CristianoCorona/DistributedSystemsLabs/lab03/internal/chord"
	"github.com/CristianoCorona/DistributedSystemsLabs/lab03/internal/chordkad"
)

// config holds the command-line flags.
type config struct {
	sizes       []int
	impls       []string
	lookups     int
	latency     time.Duration
	k, alpha, r int
	ts, tff     int // stabilize and fix_fingers/refresh intervals, ms
	tcp         int // check_predecessor interval, ms
	warmup      time.Duration
	workers     int
	outDir      string
	basePort    int
	seed        int64
}

func main() {
	cfg := config{}
	sizes := flag.String("sizes", "8,16,32,64,128", "ring sizes")
	impls := flag.String("impls", "chord,kad-plain,kad", "implementations: chord, kad-plain, kad")
	flag.IntVar(&cfg.lookups, "lookups", 300, "lookups per ring")
	flag.DurationVar(&cfg.latency, "latency", 20*time.Millisecond, "artificial delay added to every RPC during the lookups")
	flag.IntVar(&cfg.k, "k", 8, "bucket size (hybrid)")
	flag.IntVar(&cfg.alpha, "alpha", 3, "parallel queries per round (hybrid)")
	flag.IntVar(&cfg.r, "r", 4, "successor list length")
	flag.IntVar(&cfg.ts, "ts", 100, "stabilize interval, ms")
	flag.IntVar(&cfg.tff, "tff", 20, "fix_fingers / bucket refresh interval, ms")
	flag.IntVar(&cfg.tcp, "tcp", 200, "check_predecessor interval, ms")
	flag.DurationVar(&cfg.warmup, "warmup", 5*time.Second, "time to fill fingers/buckets once the ring is consistent")
	flag.IntVar(&cfg.workers, "workers", 8, "concurrent lookups")
	flag.StringVar(&cfg.outDir, "out", "bench-results", "output directory")
	flag.IntVar(&cfg.basePort, "port", 21000, "first port used (keep below 32768)")
	flag.Int64Var(&cfg.seed, "seed", 1, "random seed")
	flag.Parse()

	for _, s := range strings.Split(*sizes, ",") {
		n, err := strconv.Atoi(strings.TrimSpace(s))
		if err != nil || n < 2 {
			log.Fatalf("bad size %q", s)
		}
		cfg.sizes = append(cfg.sizes, n)
	}
	cfg.impls = strings.Split(*impls, ",")
	if err := os.MkdirAll(cfg.outDir, 0o755); err != nil {
		log.Fatal(err)
	}
	// The nodes log every lookup: too much here. Progress goes to stderr.
	log.SetOutput(io.Discard)

	rng := rand.New(rand.NewSource(cfg.seed))
	var rows []summary
	port := cfg.basePort
	for _, n := range cfg.sizes {
		for _, impl := range cfg.impls {
			fmt.Fprintf(os.Stderr, "== %s, N=%d: building the ring...\n", impl, n)
			r, err := buildRing(cfg, impl, n, port, rng)
			port += n + 10 // fresh ports for every ring: no clash with sockets still closing
			if err != nil {
				fmt.Fprintf(os.Stderr, "   %v\n", err)
				continue
			}
			chord.SetSimulatedLatency(cfg.latency)
			rs := runLookups(r, cfg.lookups, cfg.workers, rng)
			chord.SetSimulatedLatency(0)
			r.stop()
			row := summarize(impl, n, rs)
			rows = append(rows, row)
			fmt.Fprintf(os.Stderr, "   hops %.2f, latency %.0f ms, correct %.0f%%\n", row.hops, row.latencyMs, row.correctPct)
		}
	}
	writeSummary(cfg, rows)
}

// ---------------------------------------------------------------------------
// Rings of in-process nodes

// benchNode is one node of a ring, of either implementation.
type benchNode struct {
	ref      chord.NodeRef
	chord    *chord.Node    // set for "chord"
	kad      *chordkad.Node // set for "kad" and "kad-plain"
	cleanup  func()         // stops the periodic tasks
	listener net.Listener
}

// ring is a set of nodes running the same implementation.
type ring struct {
	nodes []*benchNode
}

// startNode creates one node, starts its RPC server and creates the ring
// (bootstrap == nil) or joins it.
func startNode(cfg config, impl string, port int, bootstrap *benchNode) (*benchNode, error) {
	address := "127.0.0.1"
	bn := &benchNode{}
	server := rpc.NewServer()
	switch impl {
	case "chord":
		bn.chord = chord.NewNode(address, strconv.Itoa(port), nil, cfg.ts, cfg.tff, cfg.tcp, cfg.r)
		bn.ref = bn.chord.Self
		if err := chord.RegisterRPC(server, bn.chord); err != nil {
			return nil, err
		}
	case "kad", "kad-plain":
		options := chordkad.AllOptions
		if impl == "kad-plain" {
			options = chordkad.LookupOptions{}
		}
		bn.kad = chordkad.NewNode(address, strconv.Itoa(port), nil, cfg.ts, cfg.tff, cfg.tcp, cfg.r, cfg.k, cfg.alpha, options)
		bn.ref = bn.kad.Self
		if err := chordkad.RegisterRPC(server, bn.kad); err != nil {
			return nil, err
		}
	default:
		return nil, fmt.Errorf("unknown implementation %q", impl)
	}
	listener, err := net.Listen("tcp", bn.ref.AddressAndPort)
	if err != nil {
		return nil, err
	}
	bn.listener = listener
	go func() {
		for {
			conn, err := listener.Accept()
			if err != nil {
				return // closed: the node was stopped
			}
			go server.ServeConn(conn)
		}
	}()

	switch {
	case bootstrap == nil && bn.chord != nil:
		bn.cleanup, err = bn.chord.Create()
	case bootstrap == nil:
		bn.cleanup, err = bn.kad.Create()
	case bn.chord != nil:
		bn.cleanup, err = bn.chord.Join(chord.NodeRef{AddressAndPort: bootstrap.ref.AddressAndPort})
	default:
		bn.cleanup, err = bn.kad.Join(chord.NodeRef{AddressAndPort: bootstrap.ref.AddressAndPort})
	}
	if err != nil {
		listener.Close()
		return nil, err
	}
	return bn, nil
}

// buildRing starts n nodes, one at a time, each joining through a random
// node already in the ring, then waits until the ring is consistent and for
// the warm-up period (time for fix_fingers / bucket refresh to fill the
// routing tables).
func buildRing(cfg config, impl string, n, basePort int, rng *rand.Rand) (*ring, error) {
	r := &ring{}
	for i := 0; i < n; i++ {
		var bootstrap *benchNode
		if i > 0 {
			bootstrap = r.nodes[rng.Intn(len(r.nodes))]
		}
		// A join can fail while the ring is still settling from the previous
		// joins (the nodes join 50 ms apart here): retry, as a user would.
		var bn *benchNode
		var err error
		for attempt := 0; attempt < 5; attempt++ {
			if bn, err = startNode(cfg, impl, basePort+i, bootstrap); err == nil {
				break
			}
			time.Sleep(time.Duration(cfg.ts) * time.Millisecond)
		}
		if err != nil {
			r.stop()
			return nil, fmt.Errorf("node %d: %w", i, err)
		}
		r.nodes = append(r.nodes, bn)
		time.Sleep(time.Duration(cfg.ts/2) * time.Millisecond)
	}
	deadline := time.Now().Add(60 * time.Second)
	for !r.consistent() {
		if time.Now().After(deadline) {
			r.stop()
			return nil, fmt.Errorf("ring of %d did not become consistent", n)
		}
		time.Sleep(200 * time.Millisecond)
	}
	time.Sleep(cfg.warmup)
	return r, nil
}

// stop stops every node of the ring.
func (r *ring) stop() {
	for _, bn := range r.nodes {
		bn.cleanup()
		bn.listener.Close()
	}
}

// sorted returns the nodes sorted by ID: the ground truth of who owns what.
func (r *ring) sorted() []*benchNode {
	nodes := append([]*benchNode(nil), r.nodes...)
	sort.Slice(nodes, func(a, b int) bool { return nodes[a].ref.ID.Cmp(nodes[b].ref.ID) < 0 })
	return nodes
}

// trueOwner returns the owner of key: the first node whose ID is >= key,
// wrapping around to the first node.
func trueOwner(sorted []*benchNode, key *big.Int) *benchNode {
	i := sort.Search(len(sorted), func(i int) bool { return sorted[i].ref.ID.Cmp(key) >= 0 })
	return sorted[i%len(sorted)]
}

// consistent reports whether every node's successor and predecessor are the
// true ones.
func (r *ring) consistent() bool {
	sorted := r.sorted()
	for i, bn := range sorted {
		succ := sorted[(i+1)%len(sorted)]
		pred := sorted[(i-1+len(sorted))%len(sorted)]
		var s chord.NodeRef
		var p *chord.NodeRef
		if bn.chord != nil {
			st := bn.chord.State()
			s, p = st.Successors[0], st.Predecessor
		} else {
			st := bn.kad.State()
			s, p = st.Successors[0], st.Predecessor
		}
		if s.AddressAndPort != succ.ref.AddressAndPort || p == nil || p.AddressAndPort != pred.ref.AddressAndPort {
			return false
		}
	}
	return true
}

// ---------------------------------------------------------------------------
// Lookups

// result is one lookup.
type result struct {
	hops    int // sequential round trips
	linear  int // hybrid only: steps of the linear phase
	latency time.Duration
	correct bool
}

// runLookups runs count lookups for random keys from random nodes, workers
// at a time, and checks each answer against the true owner.
func runLookups(r *ring, count, workers int, rng *rand.Rand) []result {
	sorted := r.sorted()
	type job struct {
		origin *benchNode
		key    *big.Int
	}
	jobs := make(chan job)
	results := make(chan result, count)
	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := range jobs {
				var res result
				var owner *chord.NodeRef
				var err error
				start := time.Now()
				if j.origin.chord != nil {
					owner, res.hops, err = j.origin.chord.FindSuccessorCounted(j.key)
				} else {
					var stats chordkad.LookupStats
					owner, stats, err = j.origin.kad.Lookup(j.key)
					res.hops = stats.SequentialSteps()
					res.linear = stats.LinearRPCs
				}
				res.latency = time.Since(start)
				res.correct = err == nil && owner.AddressAndPort == trueOwner(sorted, j.key).ref.AddressAndPort
				results <- res
			}
		}()
	}
	for i := 0; i < count; i++ {
		key := chord.Hash(fmt.Sprintf("bench-file-%d-%d", rng.Int63(), i))
		jobs <- job{origin: sorted[rng.Intn(len(sorted))], key: key}
	}
	close(jobs)
	wg.Wait()
	close(results)
	var out []result
	for res := range results {
		out = append(out, res)
	}
	return out
}

// ---------------------------------------------------------------------------
// Summary

// summary is one row of the results table: one implementation, one N.
type summary struct {
	impl       string
	n          int
	hops       float64 // mean
	maxHops    int
	linear     float64 // mean, hybrid only
	maxLinear  int
	latencyMs  float64 // mean
	correctPct float64
}

func summarize(impl string, n int, rs []result) summary {
	row := summary{impl: impl, n: n}
	var hops, linear, latency, correct float64
	for _, r := range rs {
		hops += float64(r.hops)
		linear += float64(r.linear)
		latency += float64(r.latency.Microseconds()) / 1000
		if r.correct {
			correct++
		}
		row.maxHops = max(row.maxHops, r.hops)
		row.maxLinear = max(row.maxLinear, r.linear)
	}
	count := float64(len(rs))
	row.hops, row.linear, row.latencyMs = hops/count, linear/count, latency/count
	row.correctPct = 100 * correct / count
	return row
}

// writeSummary prints the results as a Markdown table and as CSV (for
// plot.py), and saves both in the output directory.
func writeSummary(cfg config, rows []summary) {
	var md, csv strings.Builder
	fmt.Fprintf(&md, "%d lookups per row, %v per RPC, k=%d, alpha=%d.\n\n", cfg.lookups, cfg.latency, cfg.k, cfg.alpha)
	md.WriteString("| impl | N | hops mean | hops max | linear steps mean / max | latency mean (ms) | correct |\n")
	md.WriteString("|---|---|---|---|---|---|---|\n")
	csv.WriteString("impl,n,hops_mean,hops_max,linear_mean,linear_max,latency_ms,correct_pct\n")
	for _, r := range rows {
		linear := "-"
		if r.impl != "chord" {
			linear = fmt.Sprintf("%.2f / %d", r.linear, r.maxLinear)
		}
		fmt.Fprintf(&md, "| %s | %d | %.2f | %d | %s | %.0f | %.0f%% |\n",
			r.impl, r.n, r.hops, r.maxHops, linear, r.latencyMs, r.correctPct)
		fmt.Fprintf(&csv, "%s,%d,%.3f,%d,%.3f,%d,%.1f,%.1f\n",
			r.impl, r.n, r.hops, r.maxHops, r.linear, r.maxLinear, r.latencyMs, r.correctPct)
	}
	fmt.Print(md.String())
	os.WriteFile(filepath.Join(cfg.outDir, "summary.md"), []byte(md.String()), 0o644)
	os.WriteFile(filepath.Join(cfg.outDir, "results.csv"), []byte(csv.String()), 0o644)
}
