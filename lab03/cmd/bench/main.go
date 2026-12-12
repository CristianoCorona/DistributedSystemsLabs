// Command bench compares Chord with the Chord + Kademlia clone. It runs a
// whole ring of N nodes inside this process (each node has its own RPC
// server on its own localhost port, so every message still goes through TCP
// and net/rpc exactly as between separate clients), runs lookups from random
// nodes and writes one CSV row per lookup, plus a summary.
//
// Implementations compared:
//
//	chord      the chord package (finger table, iterative lookup)
//	kad-plain  chordkad with the plain lookup the assignment describes
//	kad        chordkad with all improvements (chordkad.AllOptions)
//	kad-pb, kad-bs, kad-sj
//	           chordkad with only one improvement (Piggyback, BestStart,
//	           SuccessorJumps), to see what each one is worth
//
// Experiments, for each implementation and each ring size N:
//
//  1. lookups on a stable ring, with an artificial delay per RPC (-latency)
//     so that latency reflects the number of sequential round trips;
//  2. maintenance traffic: RPCs per node per second on an idle ring;
//  3. routing state: entries in the finger table / buckets;
//  4. failures: kill a fraction of the nodes at once, run lookups right
//     away (before the ring repairs) and again after -repair.
//
// It also has a static mode (-static) that answers "how long is the linear
// phase?" without any network: for random rings of up to 10^5 nodes it
// computes, for random keys, how many ring positions separate the XOR-closest
// node from the key's owner.
//
// Example: go run ./cmd/bench -sizes 8,16,32,64 -lookups 500 -out bench-results
package main

import (
	"encoding/csv"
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
	failLookups int
	latency     time.Duration
	k, alpha, r int
	ts, tff     int // stabilize and fix_fingers/refresh intervals, ms
	tcp         int
	warmup      time.Duration // extra time after the ring is consistent
	repair      time.Duration // time given to the ring to repair after kills
	idle        time.Duration // window for the maintenance-traffic measure
	killFracs   []float64
	workers     int
	outDir      string
	basePort    int
	seed        int64
}

func main() {
	cfg := config{}
	sizes := flag.String("sizes", "8,16,32,64", "ring sizes")
	impls := flag.String("impls", "chord,kad-plain,kad", "implementations: chord, kad-plain, kad, kad-pb, kad-bs, kad-sj")
	kills := flag.String("kill", "0.1,0.25", "fractions of nodes to kill in the failure experiment")
	flag.IntVar(&cfg.lookups, "lookups", 500, "lookups per configuration on a stable ring")
	flag.IntVar(&cfg.failLookups, "faillookups", 200, "lookups per failure measurement")
	flag.DurationVar(&cfg.latency, "latency", 20*time.Millisecond, "artificial delay added to every RPC during lookups")
	flag.IntVar(&cfg.k, "k", 8, "bucket size (chordkad)")
	flag.IntVar(&cfg.alpha, "alpha", 3, "parallel queries per round (chordkad)")
	flag.IntVar(&cfg.r, "r", 4, "successor list length")
	flag.IntVar(&cfg.ts, "ts", 100, "stabilize interval, ms")
	flag.IntVar(&cfg.tff, "tff", 20, "fix_fingers / bucket refresh interval, ms")
	flag.IntVar(&cfg.tcp, "tcp", 200, "check_predecessor interval, ms")
	flag.DurationVar(&cfg.warmup, "warmup", 7*time.Second, "time to fill fingers/buckets after the ring is consistent")
	flag.DurationVar(&cfg.repair, "repair", 3*time.Second, "time to repair after the kills")
	flag.DurationVar(&cfg.idle, "idle", 5*time.Second, "window for measuring maintenance traffic")
	flag.IntVar(&cfg.workers, "workers", 8, "concurrent lookups")
	flag.StringVar(&cfg.outDir, "out", "bench-results", "output directory")
	flag.IntVar(&cfg.basePort, "port", 21000, "first port used")
	flag.Int64Var(&cfg.seed, "seed", 1, "random seed")
	static := flag.Bool("static", false, "only run the static analysis of the linear phase (no network)")
	flag.Parse()

	for _, s := range strings.Split(*sizes, ",") {
		n, err := strconv.Atoi(strings.TrimSpace(s))
		if err != nil || n < 2 {
			log.Fatalf("bad size %q", s)
		}
		cfg.sizes = append(cfg.sizes, n)
	}
	cfg.impls = strings.Split(*impls, ",")
	for _, s := range strings.Split(*kills, ",") {
		if f, err := strconv.ParseFloat(strings.TrimSpace(s), 64); err == nil && f > 0 && f < 1 {
			cfg.killFracs = append(cfg.killFracs, f)
		}
	}
	if err := os.MkdirAll(cfg.outDir, 0o755); err != nil {
		log.Fatal(err)
	}
	// The nodes log every lookup: far too much for thousands of them.
	// Progress goes to stderr instead.
	log.SetOutput(io.Discard)

	if *static {
		runStatic(cfg)
		return
	}
	runNetwork(cfg)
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
	alive    bool
}

// ring is a set of nodes and the implementation they run.
type ring struct {
	impl  string
	nodes []*benchNode
	mu    sync.Mutex // protects alive flags while killing
}

// startNode creates one node, starts its RPC server and creates or joins.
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
	case "kad", "kad-plain", "kad-pb", "kad-bs", "kad-sj":
		options := map[string]chordkad.LookupOptions{
			"kad":       chordkad.AllOptions,
			"kad-plain": {},
			"kad-pb":    {Piggyback: true},
			"kad-bs":    {BestStart: true},
			"kad-sj":    {SuccessorJumps: true},
		}[impl]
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
				return // closed: the node was killed
			}
			go server.ServeConn(conn)
		}
	}()

	if bootstrap == nil {
		if bn.chord != nil {
			bn.cleanup, err = bn.chord.Create()
		} else {
			bn.cleanup, err = bn.kad.Create()
		}
	} else {
		join := chord.NodeRef{AddressAndPort: bootstrap.ref.AddressAndPort}
		if bn.chord != nil {
			bn.cleanup, err = bn.chord.Join(join)
		} else {
			bn.cleanup, err = bn.kad.Join(join)
		}
	}
	if err != nil {
		listener.Close()
		return nil, err
	}
	bn.alive = true
	return bn, nil
}

// kill stops a node as a crash would: no more answers, no more messages.
func (bn *benchNode) kill() {
	bn.cleanup()
	bn.listener.Close()
	bn.alive = false
}

// buildRing starts n nodes, one at a time, each joining through a random
// node already in the ring, then waits until the ring is consistent and for
// the warm-up period.
func buildRing(cfg config, impl string, n, basePort int, rng *rand.Rand) (*ring, error) {
	r := &ring{impl: impl}
	for i := 0; i < n; i++ {
		var bootstrap *benchNode
		if i > 0 {
			bootstrap = r.nodes[rng.Intn(len(r.nodes))]
		}
		var bn *benchNode
		var err error
		for attempt := 0; attempt < 5; attempt++ { // a join can fail while the ring is still settling
			bn, err = startNode(cfg, impl, basePort+i, bootstrap)
			if err == nil {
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

// stop kills every node still alive.
func (r *ring) stop() {
	for _, bn := range r.nodes {
		if bn.alive {
			bn.kill()
		}
	}
}

// live returns the live nodes sorted by ID: the ground truth of who owns what.
func (r *ring) live() []*benchNode {
	var live []*benchNode
	for _, bn := range r.nodes {
		if bn.alive {
			live = append(live, bn)
		}
	}
	sort.Slice(live, func(a, b int) bool { return live[a].ref.ID.Cmp(live[b].ref.ID) < 0 })
	return live
}

// ownerIndex returns the index in sorted of the true owner of key: the first
// node whose ID is >= key, wrapping to the first node.
func ownerIndex(sorted []*benchNode, key *big.Int) int {
	i := sort.Search(len(sorted), func(i int) bool { return sorted[i].ref.ID.Cmp(key) >= 0 })
	return i % len(sorted)
}

// consistent reports whether every live node's successor and predecessor
// are the true ones.
func (r *ring) consistent() bool {
	live := r.live()
	for i, bn := range live {
		succ := live[(i+1)%len(live)]
		pred := live[(i-1+len(live))%len(live)]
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

// tableSize returns the average number of distinct nodes in the routing
// table (fingers, or bucket entries) of the live nodes.
func (r *ring) tableSize() float64 {
	live := r.live()
	total := 0
	for _, bn := range live {
		distinct := map[string]bool{}
		if bn.chord != nil {
			for _, f := range bn.chord.State().FingerTable {
				if f.ID != nil {
					distinct[f.AddressAndPort] = true
				}
			}
		} else {
			for _, bucket := range bn.kad.State().Buckets {
				for _, e := range bucket {
					distinct[e.AddressAndPort] = true
				}
			}
		}
		total += len(distinct)
	}
	return float64(total) / float64(len(live))
}

// ---------------------------------------------------------------------------
// Lookups

// result is one lookup, one CSV row.
type result struct {
	impl, phase  string
	n            int
	killFrac     float64
	ok, correct  bool
	steps        int // sequential round trips: Chord hops, or rounds + linear RPCs
	rpcs         int // lookup RPCs
	rounds       int
	kadRPCs      int
	linearRPCs   int
	earlyStop    bool
	xorToOwner   int // ring positions from the XOR-closest node to the owner (signed; kad only)
	startToOwner int // ring positions from where the linear phase started to the owner
	latency      time.Duration
}

// position returns the index of address in sorted, or -1.
func position(sorted []*benchNode, address string) int {
	for i, bn := range sorted {
		if bn.ref.AddressAndPort == address {
			return i
		}
	}
	return -1
}

// signedRingGap is the number of positions from index a to index b along the
// ring, the shorter way round: positive clockwise, negative counter-clockwise.
func signedRingGap(a, b, n int) int {
	d := ((b-a)%n + n) % n
	if d > n/2 {
		d -= n
	}
	return d
}

// runLookups runs count lookups for random keys from random live nodes,
// workers at a time, and checks each answer against the ground truth.
func runLookups(r *ring, count, workers int, phase string, n int, killFrac float64, rng *rand.Rand) []result {
	live := r.live()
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
				res := result{impl: r.impl, phase: phase, n: n, killFrac: killFrac, xorToOwner: -999, startToOwner: -999}
				start := time.Now()
				var owner *chord.NodeRef
				var err error
				if j.origin.chord != nil {
					var hops int
					owner, hops, err = j.origin.chord.FindSuccessorCounted(j.key)
					res.steps, res.rpcs = hops, hops
				} else {
					var stats chordkad.LookupStats
					owner, stats, err = j.origin.kad.Lookup(j.key)
					res.steps = stats.SequentialSteps()
					res.rpcs = stats.KademliaRPCs + stats.LinearRPCs
					res.rounds, res.kadRPCs, res.linearRPCs = stats.Rounds, stats.KademliaRPCs, stats.LinearRPCs
					res.earlyStop = stats.EarlyStop
					truth := ownerIndex(live, j.key)
					if p := position(live, stats.XORClosest.AddressAndPort); p >= 0 {
						res.xorToOwner = signedRingGap(p, truth, len(live))
					}
					if p := position(live, stats.LinearStart.AddressAndPort); p >= 0 {
						res.startToOwner = signedRingGap(p, truth, len(live))
					}
				}
				res.latency = time.Since(start)
				res.ok = err == nil
				res.correct = err == nil && owner.AddressAndPort == live[ownerIndex(live, j.key)].ref.AddressAndPort
				results <- res
			}
		}()
	}
	for i := 0; i < count; i++ {
		key := chord.Hash(fmt.Sprintf("bench-file-%d-%d", rng.Int63(), i))
		jobs <- job{origin: live[rng.Intn(len(live))], key: key}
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
// The network experiments

// summaryRow is one line of the summary table.
type summaryRow struct {
	impl                     string
	n                        int
	stepsMean, stepsP95      float64
	stepsMax                 int
	rpcsMean                 float64
	latMeanMs, latP95Ms      float64
	linearMean, linearMax    float64 // kad: linear RPCs
	xorGapMeanAbs, xorGapMax float64 // kad: |positions| XOR-closest -> owner
	earlyStopPct             float64
	correctPct               float64
	tableSize                float64
	maintRPCsPerNodeSec      float64
	maintByMethod            string
	failure                  []string // "kill 10%: before 97.5% / after 100%"
}

func runNetwork(cfg config) {
	rng := rand.New(rand.NewSource(cfg.seed))
	lookupsFile, err := os.Create(filepath.Join(cfg.outDir, "lookups.csv"))
	if err != nil {
		log.Fatal(err)
	}
	defer lookupsFile.Close()
	w := csv.NewWriter(lookupsFile)
	defer w.Flush()
	w.Write([]string{"impl", "n", "phase", "kill_frac", "ok", "correct", "steps", "rpcs", "rounds", "kad_rpcs", "linear_rpcs", "early_stop", "xor_to_owner", "start_to_owner", "latency_ms"})
	writeResults := func(rs []result) {
		for _, res := range rs {
			w.Write([]string{res.impl, strconv.Itoa(res.n), res.phase, fmt.Sprint(res.killFrac),
				fmt.Sprint(res.ok), fmt.Sprint(res.correct), strconv.Itoa(res.steps), strconv.Itoa(res.rpcs),
				strconv.Itoa(res.rounds), strconv.Itoa(res.kadRPCs), strconv.Itoa(res.linearRPCs), fmt.Sprint(res.earlyStop),
				strconv.Itoa(res.xorToOwner), strconv.Itoa(res.startToOwner),
				fmt.Sprintf("%.3f", float64(res.latency.Microseconds())/1000)})
		}
		w.Flush()
	}

	var rows []summaryRow
	port := cfg.basePort
	for _, n := range cfg.sizes {
		for _, impl := range cfg.impls {
			fmt.Fprintf(os.Stderr, "== %s, N=%d: building ring...\n", impl, n)
			r, err := buildRing(cfg, impl, n, port, rng)
			port += n + 10 // fresh ports for every ring: no clash with sockets still closing
			if err != nil {
				fmt.Fprintf(os.Stderr, "   %v\n", err)
				continue
			}
			row := summaryRow{impl: impl, n: n, tableSize: r.tableSize()}

			// 2. Maintenance traffic on the idle ring (no delay, no lookups).
			before := chord.RPCCounts()
			time.Sleep(cfg.idle)
			methods, diff := chord.RPCCountsDiff(before, chord.RPCCounts())
			var total int64
			var parts []string
			for _, m := range methods {
				total += diff[m]
				parts = append(parts, fmt.Sprintf("%s=%.1f", strings.TrimPrefix(m, "Node."), float64(diff[m])/float64(n)/cfg.idle.Seconds()))
			}
			row.maintRPCsPerNodeSec = float64(total) / float64(n) / cfg.idle.Seconds()
			row.maintByMethod = strings.Join(parts, " ")

			// 1. Lookups on the stable ring, with the artificial delay.
			fmt.Fprintf(os.Stderr, "   %d lookups...\n", cfg.lookups)
			chord.SetSimulatedLatency(cfg.latency)
			rs := runLookups(r, cfg.lookups, cfg.workers, "stable", n, 0, rng)
			chord.SetSimulatedLatency(0)
			writeResults(rs)
			summarize(&row, rs)

			// 4. Failures. Every kill fraction gets a fresh ring, so that
			// the second experiment does not start from a damaged one.
			r.stop()
			for _, frac := range cfg.killFracs {
				fr, err := buildRing(cfg, impl, n, port, rng)
				port += n + 10
				if err != nil {
					fmt.Fprintf(os.Stderr, "   %v\n", err)
					continue
				}
				kills := int(float64(n)*frac + 0.5)
				if kills < 1 {
					kills = 1
				}
				for _, i := range rng.Perm(n)[:kills] {
					fr.nodes[i].kill()
				}
				rsBefore := runLookups(fr, cfg.failLookups, cfg.workers, "after-kill", n, frac, rng)
				time.Sleep(cfg.repair)
				rsAfter := runLookups(fr, cfg.failLookups, cfg.workers, "repaired", n, frac, rng)
				writeResults(rsBefore)
				writeResults(rsAfter)
				row.failure = append(row.failure, fmt.Sprintf("kill %d/%d: %.1f%% correct right after, %.1f%% after %v",
					kills, n, pctCorrect(rsBefore), pctCorrect(rsAfter), cfg.repair))
				fr.stop()
			}
			rows = append(rows, row)
			fmt.Fprintf(os.Stderr, "   steps mean %.2f, latency mean %.1f ms, correct %.1f%%\n", row.stepsMean, row.latMeanMs, row.correctPct)
		}
	}
	writeSummary(cfg, rows)
}

func pctCorrect(rs []result) float64 {
	c := 0
	for _, r := range rs {
		if r.correct {
			c++
		}
	}
	return 100 * float64(c) / float64(len(rs))
}

// percentile returns the p-th percentile (0..100) of sorted values.
func percentile(sorted []float64, p float64) float64 {
	if len(sorted) == 0 {
		return 0
	}
	i := int(p / 100 * float64(len(sorted)-1))
	return sorted[i]
}

func summarize(row *summaryRow, rs []result) {
	var steps, lat []float64
	var rpcs, linear, xorAbs float64
	xorCount, early := 0, 0
	for _, r := range rs {
		steps = append(steps, float64(r.steps))
		lat = append(lat, float64(r.latency.Microseconds())/1000)
		rpcs += float64(r.rpcs)
		linear += float64(r.linearRPCs)
		if float64(r.linearRPCs) > row.linearMax {
			row.linearMax = float64(r.linearRPCs)
		}
		if r.steps > row.stepsMax {
			row.stepsMax = r.steps
		}
		if r.xorToOwner != -999 {
			g := r.xorToOwner
			if g < 0 {
				g = -g
			}
			xorAbs += float64(g)
			xorCount++
			if float64(g) > row.xorGapMax {
				row.xorGapMax = float64(g)
			}
		}
		if r.earlyStop {
			early++
		}
	}
	sort.Float64s(steps)
	sort.Float64s(lat)
	n := float64(len(rs))
	row.stepsMean = mean(steps)
	row.stepsP95 = percentile(steps, 95)
	row.rpcsMean = rpcs / n
	row.latMeanMs = mean(lat)
	row.latP95Ms = percentile(lat, 95)
	row.linearMean = linear / n
	if xorCount > 0 {
		row.xorGapMeanAbs = xorAbs / float64(xorCount)
	}
	row.earlyStopPct = 100 * float64(early) / n
	row.correctPct = pctCorrect(rs)
}

func mean(v []float64) float64 {
	s := 0.0
	for _, x := range v {
		s += x
	}
	return s / float64(len(v))
}

// writeSummary prints the summary as Markdown tables and saves it.
func writeSummary(cfg config, rows []summaryRow) {
	var b strings.Builder
	fmt.Fprintf(&b, "Settings: latency %v per RPC, k=%d, alpha=%d, r=%d, ts=%dms, tff=%dms, tcp=%dms, %d lookups per row, %d concurrent.\n\n",
		cfg.latency, cfg.k, cfg.alpha, cfg.r, cfg.ts, cfg.tff, cfg.tcp, cfg.lookups, cfg.workers)
	b.WriteString("| impl | N | steps mean | steps p95 | steps max | RPCs mean | latency mean (ms) | latency p95 (ms) | linear RPCs mean / max | XOR-closest→owner mean / max | early stop | correct | table size | maintenance RPC/node/s |\n")
	b.WriteString("|---|---|---|---|---|---|---|---|---|---|---|---|---|---|\n")
	for _, r := range rows {
		linear, gap, early := "-", "-", "-"
		if r.impl != "chord" {
			linear = fmt.Sprintf("%.2f / %.0f", r.linearMean, r.linearMax)
			if r.xorGapMeanAbs > 0 || r.xorGapMax > 0 {
				gap = fmt.Sprintf("%.2f / %.0f", r.xorGapMeanAbs, r.xorGapMax)
			}
			early = fmt.Sprintf("%.0f%%", r.earlyStopPct)
		}
		fmt.Fprintf(&b, "| %s | %d | %.2f | %.0f | %d | %.2f | %.1f | %.1f | %s | %s | %s | %.1f%% | %.1f | %.1f |\n",
			r.impl, r.n, r.stepsMean, r.stepsP95, r.stepsMax, r.rpcsMean, r.latMeanMs, r.latP95Ms, linear, gap, early, r.correctPct, r.tableSize, r.maintRPCsPerNodeSec)
	}
	b.WriteString("\nMaintenance traffic by method (RPC/node/s):\n\n")
	for _, r := range rows {
		fmt.Fprintf(&b, "- %s N=%d: %s\n", r.impl, r.n, r.maintByMethod)
	}
	if len(cfg.killFracs) > 0 {
		b.WriteString("\nFailures (lookups whose answer is the true live owner):\n\n")
		for _, r := range rows {
			fmt.Fprintf(&b, "- %s N=%d: %s\n", r.impl, r.n, strings.Join(r.failure, "; "))
		}
	}
	fmt.Print(b.String())
	os.WriteFile(filepath.Join(cfg.outDir, "summary.md"), []byte(b.String()), 0o644)
}
