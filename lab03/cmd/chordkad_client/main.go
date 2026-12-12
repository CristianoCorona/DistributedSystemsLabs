// Command chordkad_client runs one node of the Chord + Kademlia clone
// (internal/chordkad): Chord ownership and ring maintenance, Kademlia
// k-buckets and lookup. It is a copy of chord_client with the same flags and
// commands, so the demo and the tests treat both the same way, plus:
//
//	-k <Number>      bucket size, and nodes returned by FindClosest (default 8)
//	--alpha <Number> parallel queries per lookup round (default 3)
//	--improve=false  plain lookup, without the improvements (see LookupOptions)
//
// --tff is the interval between bucket refreshes, which replace fix_fingers.
package main

import (
	"bufio"
	"errors"
	"flag"
	"fmt"
	"log"
	"math/big"
	"net"
	"net/rpc"
	"os"
	"path/filepath"
	"strconv"
	"strings"

	"github.com/CristianoCorona/DistributedSystemsLabs/lab03/internal/chord"
	"github.com/CristianoCorona/DistributedSystemsLabs/lab03/internal/chordkad"
	"github.com/CristianoCorona/DistributedSystemsLabs/lab03/internal/filestore"
)

// main only turns run's result into the exit status. os.Exit skips deferred
// calls, so the real work lives in run, whose defers (closing the log, the
// RPC server, the periodic tasks) all execute before we exit.
func main() {
	os.Exit(run())
}

// run starts the node and runs the command loop. It returns the process exit
// status: 0 after Quit or EOF, 1 when the node could not start (RPC server,
// join), so scripts can tell that the node is not running.
func run() int {

	// setupLogging() runs now and returns the function that closes the log;
	// the second () is what defer calls when run returns.
	defer setupLogging()()

	log.Println("Parse command line arguments")

	var address, joinAddress string
	var port, joinPort, stabilizationInterval, fixFingerInterval, checkPredecessorInterval, successorCount int
	var nodeID *big.Int // stays nil without -i, so NewNode hashes "<ip>:<port>"
	var bucketSize, alpha int
	var improve bool

	parseArguments(
		&address,
		&port,
		&joinAddress,
		&joinPort,
		&stabilizationInterval,
		&fixFingerInterval,
		&checkPredecessorInterval,
		&successorCount,
		&nodeID,
		&bucketSize,
		&alpha,
		&improve,
	)

	log.Printf("Starting Chord node at %s:%d", address, port)

	// The node is returned locked: incoming RPCs wait until Create or Join
	// below has set its successor.
	options := chordkad.LookupOptions{} // the plain lookup
	if improve {
		options = chordkad.AllOptions
	}
	node := chordkad.NewNode(
		address,
		strconv.Itoa(port),
		nodeID,
		stabilizationInterval,
		fixFingerInterval,
		checkPredecessorInterval,
		successorCount,
		bucketSize,
		alpha,
		options,
	)
	// One directory per node: several nodes started from the same directory
	// (test.py, a local demo) must not see or overwrite each other's files.
	storeDir := filepath.Join("filestore", address+"_"+strconv.Itoa(port))
	fs := filestore.NewFileStore(storeDir)

	// Key handover (Chord moves keys when a node joins, §IV.E.1): we own the
	// keys in (predecessor, us]. When our predecessor notifies us, every file
	// whose key is outside that interval belongs to the predecessor (it
	// joined in between, or came back), so we send it there; otherwise a
	// Lookup, which goes to the new owner, would not find it. Set before the
	// RPC server starts, so the node never reads it while it is written.
	node.OnPredecessorNotify = func(predecessor chord.NodeRef) {
		moved, err := fs.TransferTo(predecessor.AddressAndPort, func(filename string) bool {
			return !chord.InInterval(predecessor.ID, node.Self.ID, chord.Hash(filename), true)
		})
		if moved > 0 || err != nil {
			log.Printf("Moved %d files to predecessor %s (error: %v)", moved, predecessor.AddressAndPort, err)
		}
	}

	// The server must run before Join: as soon as our successor learns
	// about us, other nodes start sending us RPCs.
	rpcClose, err := startRPCServer(address+":"+strconv.Itoa(port), node, fs)
	if err != nil {
		log.Printf("Starting RPC server: %v", err)
		return 1
	}
	defer func() {
		if err := rpcClose(); err != nil {
			log.Printf("Stopping RPC server: %v", err)
		}
	}()

	if joinAddress != "" && joinPort != -1 {
		joinNode := chord.NodeRef{
			AddressAndPort: joinAddress + ":" + strconv.Itoa(joinPort),
		}
		// The ID of the node we join is not needed: only its address is used
		// to send the first lookup.
		cleanup, err := node.Join(joinNode)
		if err != nil {
			// Exit (running the deferred cleanups) instead of panicking: a
			// wrong --ja/--jp, or an -i already taken by another node, is a
			// user error, not a bug.
			log.Printf("Join failed: %v", err)
			fmt.Println("Join failed:", err)
			return 1
		}
		defer cleanup()
	} else {
		cleanup, err := node.Create()
		if err != nil {
			panic(err)
		}
		defer cleanup()
	}

	log.Println("Chord node started. Enter commands (type 'Help' for a list of commands).")

	// The command loop. The periodic tasks and the RPC server keep running in
	// their own goroutines while we wait for input here. EOF on stdin (Ctrl+D,
	// or a closed pipe) ends the loop like Quit.
	scanner := bufio.NewScanner(os.Stdin)
	for {
		printPrompt()
		if !scanner.Scan() {
			break
		}
		line := scanner.Text()
		if quit := handleCommand(line, node, fs); quit {
			break
		}
	}
	if err := scanner.Err(); err != nil {
		fmt.Fprintln(os.Stderr, "Error reading from stdin:", err)
	}
	return 0
}

// handleCommand runs one command line and reports whether the user asked to
// quit. Quit returns to run instead of calling os.Exit, so run's deferred
// cleanups (tickers, RPC server, log file) run. Each command also has a
// lower-case form and a short alias.
func handleCommand(line string, node *chordkad.Node, filestore *filestore.FileStore) (quit bool) {
	fields := strings.Fields(line) // splits on any run of spaces and tabs
	if len(fields) == 0 {
		return false // empty or blank line: nothing to do
	}
	command, args := fields[0], fields[1:]
	switch command {
	case "Help", "help", "h":
		handleHelp()
	case "Quit", "quit", "q":
		return true
	case "Lookup", "lookup", "lu":
		handleLookup(node, args)
	case "StoreFile", "storefile", "sf":
		handleStoreFile(node, args)
	case "PrintState", "printstate", "ps":
		handlePrintState(node, filestore)
	default:
		fmt.Println("Unknown command. Type 'Help' for a list of commands.")
	}
	return false
}

// handlePrintState prints the node, its files, its successor list, its
// predecessor and its non-empty k-buckets. The routing state is read through
// node.State(), a copy taken under the node's lock, so the printout is
// consistent and does not race with the periodic tasks.
func handlePrintState(node *chordkad.Node, filestore *filestore.FileStore) {
	state := node.State()
	fmt.Println(state.Self.NodeInformation())
	fmt.Println(filestore.FileInformation())
	fmt.Println("Successors:")
	for _, s := range state.Successors {
		if s.ID != nil {
			fmt.Println("  " + s.NodeInformation())
		} else {
			fmt.Println("  nil")
		}
	}

	fmt.Println("Predecessor:")
	if state.Predecessor != nil {
		fmt.Println("  " + state.Predecessor.NodeInformation())
	} else {
		fmt.Println("  nil")
	}

	// The k-buckets replace the finger table: only non-empty buckets are
	// printed. Bucket i holds nodes at XOR distance [2^i, 2^(i+1)), least
	// recently seen first.
	fmt.Println("K-buckets:")
	for i, bucket := range state.Buckets {
		if len(bucket) == 0 {
			continue
		}
		fmt.Printf("  %d:\n", i)
		for _, ref := range bucket {
			fmt.Println("    " + ref.NodeInformation())
		}
	}
}

// handleStoreFile reads a local file, finds the node that owns the hash of
// its name, and sends it there with a FileStore.StoreFile RPC.
func handleStoreFile(node *chordkad.Node, args []string) {
	if len(args) == 0 {
		fmt.Println("Usage: StoreFile <filepath>")
		return
	}
	content, err := os.ReadFile(args[0])
	if err != nil {
		fmt.Println("Error reading file:", err)
		return
	}
	// The ring stores files by name, not by local path: "/tmp/a.txt" and
	// "a.txt" are the same file for Lookup, which only gets a name.
	filename := filepath.Base(args[0])
	successor, err := node.FindSuccessorIterative(chord.Hash(filename))
	if err != nil {
		fmt.Println("Error finding successor:", err)
		return
	}
	rpcArgs := filestore.StoreFileArgs{
		Filename: filename,
		Content:  content,
	}
	reply := filestore.StoreFileReply{}
	err = chord.Call(successor.AddressAndPort, "FileStore.StoreFile", &rpcArgs, &reply)
	if err != nil {
		fmt.Println("Error storing file:", err)
		return
	}
	fmt.Println("File stored successfully on node", successor.AddressAndPort)
}

// handleLookup finds the owner of the hash of a file name and fetches the
// file from it. It prints the owner's ID, address and port, and the content,
// as the assignment asks. A file stored on a node that has since died is
// reported as an error: there are no replicas in the basic part.
func handleLookup(node *chordkad.Node, args []string) {
	if len(args) == 0 {
		fmt.Println("Usage: Lookup <filename>")
		return
	}
	successor, stats, err := node.Lookup(chord.Hash(args[0]))
	if err != nil {
		fmt.Println("Error finding successor:", err)
		return
	}
	// The cost of the two phases, useful to show the lookup in the demo.
	fmt.Printf("Owner found after %d Kademlia rounds (%d FindClosest RPCs) and %d linear steps (early stop: %v)\n",
		stats.Rounds, stats.KademliaRPCs, stats.LinearRPCs, stats.EarlyStop)
	rpcArgs := filestore.GetFileArgs{
		Filename: args[0],
	}
	reply := filestore.GetFileReply{}
	err = chord.Call(successor.AddressAndPort, "FileStore.GetFile", &rpcArgs, &reply)
	if err != nil {
		fmt.Println("Error looking up file:", err)
		return
	}
	fmt.Println("File content (stored on node " + successor.NodeInformation() + "):")
	fmt.Println(string(reply.Content))
}

// handleHelp lists the commands.
func handleHelp() {
	fmt.Println("Available commands:")
	fmt.Println("  Help - Show this help message")
	fmt.Println("  Lookup <filename> - Look up a file in the Chord network")
	fmt.Println("  StoreFile <filepath> - Store a file in the Chord network")
	fmt.Println("  PrintState - Print the state of the Chord node")
	fmt.Println("  Quit - Quit the client")
}

// printPrompt is printed before each command is read.
func printPrompt() {
	fmt.Println("Enter command (type 'Help' for a list of commands):")
	fmt.Print("> ")
}

// parseArguments reads and validates the command-line flags, exiting with a
// message on any invalid value. The flag package accepts both -ja and --ja,
// so the assignment's double-dash examples work. -1 and 0 are "not given"
// markers: no valid port is -1, and every interval must be at least 1.
func parseArguments(
	address *string,
	port *int,
	joinAddress *string,
	joinPort *int,
	stabilizationInterval *int,
	fixFingerInterval *int,
	checkPredecessorInterval *int,
	successorCount *int,
	nodeID **big.Int, // a pointer to main's pointer: left nil unless -i is given
	bucketSize *int,
	alpha *int,
	improve *bool,
) {
	flag.StringVar(address, "a", "", "Address to listen on (ip address)")
	flag.IntVar(port, "p", -1, "Port to listen on (port number)")
	flag.StringVar(joinAddress, "ja", "", "Address of the existing node to join (ip address)")
	flag.IntVar(joinPort, "jp", -1, "Port of the existing node to join (port number)")
	flag.IntVar(stabilizationInterval, "ts", 0, "Time in milliseconds between stabilization runs [1, 60000]")
	flag.IntVar(fixFingerInterval, "tff", 0, "Time in milliseconds between bucket refreshes (replaces fix fingers) [1, 60000]")
	flag.IntVar(checkPredecessorInterval, "tcp", 0, "Time in milliseconds between check predecessor runs [1, 60000]")
	flag.IntVar(successorCount, "r", 0, "Number of successors to maintain [1, 32]")
	flag.IntVar(bucketSize, "k", 8, "Bucket size, and number of nodes returned by FindClosest [1, 32]")
	flag.IntVar(alpha, "alpha", 3, "Parallel queries per lookup round [1, 8]")
	flag.BoolVar(improve, "improve", true, "Use the lookup improvements (piggybacked neighbours, best start, successor jumps)")
	id := flag.String("i", "", "Node ID (optional, if not provided, it will be generated from the address and port)")
	flag.Parse()

	if *address == "" {
		fmt.Println("-a <address> is required")
		os.Exit(1)
	}
	if *port == -1 {
		fmt.Println("-p <port> is required")
		os.Exit(1)
	}
	if *joinAddress == "" && *joinPort != -1 {
		fmt.Println("-ja <address> is required when -jp <port> is provided")
		os.Exit(1)
	}
	if *joinAddress != "" && *joinPort == -1 {
		fmt.Println("-jp <port> is required when -ja <address> is provided")
		os.Exit(1)
	}
	if *stabilizationInterval < 1 || *stabilizationInterval > 60000 {
		fmt.Println("-ts <interval> must be in the range [1, 60000]")
		os.Exit(1)
	}
	if *fixFingerInterval < 1 || *fixFingerInterval > 60000 {
		fmt.Println("-tff <interval> must be in the range [1, 60000]")
		os.Exit(1)
	}
	if *checkPredecessorInterval < 1 || *checkPredecessorInterval > 60000 {
		fmt.Println("-tcp <interval> must be in the range [1, 60000]")
		os.Exit(1)
	}
	if *successorCount < 1 || *successorCount > 32 {
		fmt.Println("-r <count> must be in the range [1, 32]")
		os.Exit(1)
	}
	if *bucketSize < 1 || *bucketSize > 32 {
		fmt.Println("-k <size> must be in the range [1, 32]")
		os.Exit(1)
	}
	if *alpha < 1 || *alpha > 8 {
		fmt.Println("-alpha <count> must be in the range [1, 8]")
		os.Exit(1)
	}
	if *id != "" {
		// -i is read as hexadecimal, the usual way to write a SHA-1 digest.
		// 40 hex digits are 160 bits: a longer ID would not fit in the ring.
		parsed, ok := new(big.Int).SetString(*id, 16)
		if !ok || parsed.Sign() < 0 || len(strings.TrimLeft(*id, "0")) > 40 {
			fmt.Println("-i <id> must be a hexadecimal number of at most 40 digits")
			os.Exit(1)
		}
		*nodeID = parsed
	}
}

// setupLogging sends the log package's output to chordkad_client.log (appending,
// so restarts keep the history) and returns a function that closes the file.
func setupLogging() (closeLog func()) {
	logFile, err := os.OpenFile("chordkad_client.log", os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0666)
	if err != nil {
		log.Fatalf("Failed to open log file: %v", err)
	}
	log.SetOutput(logFile)
	log.SetFlags(log.Ldate | log.Ltime | log.Lshortfile)
	log.Println("Logging initialized")
	return func() {
		logFile.Close()
	}
}

// startRPCServer listens on address and serves both RPC services, "Node"
// (Chord) and "FileStore", on the same port. It returns a function that stops
// accepting connections and waits for the accept loop to exit.
func startRPCServer(address string, node *chordkad.Node, fs *filestore.FileStore) (func() error, error) {
	// A dedicated server rather than rpc.DefaultServer: the services are
	// registered explicitly, and nothing else in the process can add to it.
	server := rpc.NewServer()

	if err := chordkad.RegisterRPC(server, node); err != nil {
		return nil, fmt.Errorf("registering Chord RPC service: %w", err)
	}
	if err := filestore.RegisterRPC(server, fs); err != nil {
		return nil, fmt.Errorf("registering file-store RPC service: %w", err)
	}

	listener, err := net.Listen("tcp", address)
	if err != nil {
		return nil, fmt.Errorf("listening on %s: %w", address, err)
	}

	// Accept loop: one goroutine per connection, so a slow client never
	// blocks the others. Each connection carries one call (see chord.Call).
	// done is closed when the loop exits, so the stop function can wait for it.
	done := make(chan struct{})
	go func() {
		defer close(done)
		for {
			conn, err := listener.Accept()
			if err != nil {
				// net.ErrClosed is the normal way out, after the stop
				// function closed the listener: do not log it as an error.
				if !errors.Is(err, net.ErrClosed) {
					log.Printf("Accepting RPC connection: %v", err)
				}
				return
			}
			go server.ServeConn(conn)
		}
	}()

	return func() error {
		err := listener.Close()
		<-done
		if errors.Is(err, net.ErrClosed) {
			return nil
		}
		return err
	}, nil
}
