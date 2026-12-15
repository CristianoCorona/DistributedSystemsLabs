// Command chord_client runs one Chord node and a small shell on stdin to
// use it (Lookup, StoreFile, PrintState). Example, from the assignment:
//
//	chord -a 128.8.126.63 -p 4170 --ts 1000 --tff 300 --tcp 1000 -r 4
//	chord -a 128.8.126.63 -p 4171 --ja 128.8.126.63 --jp 4170 --ts 1000 --tff 300 --tcp 1000 -r 4
//
// Two optional flags are for the cloud deployment (docs/cloud.md). -b is the
// address the RPC server listens on, when it differs from -a, the address
// the other nodes use to reach us: in a Docker container on EC2, -a is the
// instance's private IP, which only the host has, so the container listens
// on -b 0.0.0.0 and Docker forwards the published port to it. --rt is the
// RPC timeout in milliseconds, to raise for nodes in different regions.
//
// This file only wires things together: the protocol is in internal/chord,
// the storage in internal/filestore. stdout is kept for command output, so
// all diagnostics go to chord_client.log in the current directory.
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
	"time"

	"github.com/CristianoCorona/DistributedSystemsLabs/lab03/internal/chord"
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

	var address, bindAddress, joinAddress string
	var port, joinPort, stabilizationInterval, fixFingerInterval, checkPredecessorInterval, successorCount, rpcTimeout int
	var nodeID *big.Int // stays nil without -i, so NewNode hashes "<ip>:<port>"

	parseArguments(
		&address,
		&bindAddress,
		&port,
		&joinAddress,
		&joinPort,
		&stabilizationInterval,
		&fixFingerInterval,
		&checkPredecessorInterval,
		&successorCount,
		&rpcTimeout,
		&nodeID,
	)

	// Before anything sends an RPC: the timeout is read without a lock.
	chord.SetRPCTimeout(time.Duration(rpcTimeout) * time.Millisecond)

	log.Printf("Starting Chord node at %s:%d (listening on %s, RPC timeout %d ms)", address, port, bindAddress, rpcTimeout)

	// The node is returned locked: incoming RPCs wait until Create or Join
	// below has set its successor.
	node := chord.NewNode(
		address,
		strconv.Itoa(port),
		nodeID,
		stabilizationInterval,
		fixFingerInterval,
		checkPredecessorInterval,
		successorCount,
	)
	// One directory per node: several nodes started from the same directory
	// (test.py, a local demo) must not see or overwrite each other's files.
	storeDir := filepath.Join("filestore", address+"_"+strconv.Itoa(port))
	fs := filestore.NewFileStore(storeDir)

	// Replicas (bonus 3) go to our successor list, as the paper suggests
	// (§V.A): those are the nodes that take over our keys, in order, if we
	// die. Ourselves excluded: in a ring smaller than r+1 nodes the list
	// can wrap around to us, and in a ring of one node it is only us.
	fs.ReplicaTargets = func() []string {
		_, successors := node.Neighbors()
		var targets []string
		for _, s := range successors {
			if s.ID != nil && s.ID.Cmp(node.Self.ID) != 0 {
				targets = append(targets, s.AddressAndPort)
			}
		}
		return targets
	}

	// Runs every time our predecessor notifies us (every --ts ms). We own
	// the keys in (predecessor, us], and the two steps below make the roles
	// of the stored files agree with that interval:
	//
	//  1. Promotion: a replica whose key is now ours means that its owner,
	//     a node between our old and our new predecessor, has died. We take
	//     over as primary (and SyncReplicas re-creates its replicas).
	//  2. Handover (Chord moves keys when a node joins, §IV.E.1): a primary
	//     whose key is outside the interval belongs to the predecessor (it
	//     joined in between, or came back), so we send it there; otherwise a
	//     Lookup, which goes to the new owner, would not find it. Our copy is
	//     demoted to replica, not deleted: we are the new owner's successor.
	//
	// Set before the RPC server starts, so the node never reads it while it
	// is written.
	node.OnPredecessorNotify = func(predecessor chord.NodeRef) {
		owned := func(filename string) bool {
			return chord.InInterval(predecessor.ID, node.Self.ID, chord.Hash(filename), true)
		}
		if promoted := fs.PromoteReplicas(owned); promoted > 0 {
			log.Printf("Promoted %d replicas to primary (predecessor is now %s)", promoted, predecessor.AddressAndPort)
		}
		moved, err := fs.TransferTo(predecessor.AddressAndPort, func(filename string) bool {
			return !owned(filename)
		})
		if moved > 0 || err != nil {
			log.Printf("Handed %d files over to predecessor %s (error: %v)", moved, predecessor.AddressAndPort, err)
		}
	}

	// The server must run before Join: as soon as our successor learns
	// about us, other nodes start sending us RPCs.
	// It listens on the bind address (-b, by default -a): the address we
	// advertise to the ring is node.Self.AddressAndPort, set from -a above.
	rpcClose, err := startRPCServer(net.JoinHostPort(bindAddress, strconv.Itoa(port)), node, fs)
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

	// Periodic replication, at the stabilize rate: it follows the changes of
	// the successor list that Stabilize finds.
	defer fs.StartReplication(time.Duration(stabilizationInterval) * time.Millisecond)()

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
func handleCommand(line string, node *chord.Node, filestore *filestore.FileStore) (quit bool) {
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
// predecessor and its finger table. The routing state is read through
// node.State(), a copy taken under the node's lock, so the printout is
// consistent and does not race with the periodic tasks.
func handlePrintState(node *chord.Node, filestore *filestore.FileStore) {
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

	// Consecutive fingers that point to the same node are printed once, as
	// a range ("1-150: node"), which the assignment allows: with few nodes,
	// most of the 160 fingers are equal. Index 0 is unused (1-indexed table).
	fmt.Println("Finger Table:")
	for i := 1; i < len(state.FingerTable); {
		finger := state.FingerTable[i]
		// Advance j to the first finger that differs from finger i. Empty
		// fingers (ID nil) form ranges of their own.
		j := i + 1
		for ; j < len(state.FingerTable); j++ {
			nextFinger := state.FingerTable[j]
			if (nextFinger.ID == nil && finger.ID != nil) ||
				(nextFinger.ID != nil && finger.ID == nil) ||
				finger.ID.Cmp(nextFinger.ID) != 0 {
				break
			}
		}
		fingerIndex := strconv.Itoa(i)
		if j != i+1 {
			fingerIndex += "-" + strconv.Itoa(j-1)
		}
		nodeInfo := "nil"
		if finger.ID != nil {
			nodeInfo = finger.NodeInformation()
		}
		fmt.Println("  " + fingerIndex + ": " + nodeInfo)
		i = j // the next range starts at the first different finger
	}
}

// handleStoreFile reads a local file, finds the node that owns the hash of
// its name, and sends it there with a FileStore.StoreFile RPC.
func handleStoreFile(node *chord.Node, args []string) {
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
	fmt.Printf("File stored successfully on node %s (replicated on %d successors)\n", successor.AddressAndPort, reply.Replicas)
}

// handleLookup finds the owner of the hash of a file name and fetches the
// file from it. It prints the owner's ID, address and port, and the content,
// as the assignment asks. If the owner has died, the lookup already returns
// its successor, which serves the file from its replica (or from the primary
// it promoted the replica to).
func handleLookup(node *chord.Node, args []string) {
	if len(args) == 0 {
		fmt.Println("Usage: Lookup <filename>")
		return
	}
	successor, err := node.FindSuccessorIterative(chord.Hash(args[0]))
	if err != nil {
		fmt.Println("Error finding successor:", err)
		return
	}
	rpcArgs := filestore.GetFileArgs{
		Filename: args[0],
	}
	reply := filestore.GetFileReply{}
	err = chord.Call(successor.AddressAndPort, "FileStore.GetFile", &rpcArgs, &reply)
	if err != nil {
		fmt.Println("Error looking up file:", err)
		return
	}
	source := ""
	if reply.FromReplica {
		source = ", served from a replica"
	}
	fmt.Println("File content (stored on node " + successor.NodeInformation() + source + "):")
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
	bindAddress *string,
	port *int,
	joinAddress *string,
	joinPort *int,
	stabilizationInterval *int,
	fixFingerInterval *int,
	checkPredecessorInterval *int,
	successorCount *int,
	rpcTimeout *int,
	nodeID **big.Int, // a pointer to main's pointer: left nil unless -i is given
) {
	flag.StringVar(address, "a", "", "Address other nodes use to reach this node (ip address); also the listen address unless -b is given")
	flag.StringVar(bindAddress, "b", "", "Address to listen on, if different from -a (e.g. 0.0.0.0 in a Docker container with a published port)")
	flag.IntVar(port, "p", -1, "Port to listen on (port number)")
	flag.StringVar(joinAddress, "ja", "", "Address of the existing node to join (ip address)")
	flag.IntVar(joinPort, "jp", -1, "Port of the existing node to join (port number)")
	flag.IntVar(stabilizationInterval, "ts", 0, "Time in milliseconds between stabilization runs [1, 60000]")
	flag.IntVar(fixFingerInterval, "tff", 0, "Time in milliseconds between fix finger runs [1, 60000]")
	flag.IntVar(checkPredecessorInterval, "tcp", 0, "Time in milliseconds between check predecessor runs [1, 60000]")
	flag.IntVar(successorCount, "r", 0, "Number of successors to maintain [1, 32]")
	flag.IntVar(rpcTimeout, "rt", 500, "RPC timeout in milliseconds [1, 60000] (raise it for nodes in different regions)")
	id := flag.String("i", "", "Node ID (optional, if not provided, it will be generated from the address and port)")
	flag.Parse()

	if *address == "" {
		fmt.Println("-a <address> is required")
		os.Exit(1)
	}
	if *bindAddress == "" {
		*bindAddress = *address // the usual case: listen where we are reached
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
	if *rpcTimeout < 1 || *rpcTimeout > 60000 {
		fmt.Println("-rt <timeout> must be in the range [1, 60000]")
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

// setupLogging sends the log package's output to chord_client.log (appending,
// so restarts keep the history) and returns a function that closes the file.
func setupLogging() (closeLog func()) {
	logFile, err := os.OpenFile("chord_client.log", os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0666)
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
func startRPCServer(address string, node *chord.Node, fs *filestore.FileStore) (func() error, error) {
	// A dedicated server rather than rpc.DefaultServer: the services are
	// registered explicitly, and nothing else in the process can add to it.
	server := rpc.NewServer()

	if err := chord.RegisterRPC(server, node); err != nil {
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
