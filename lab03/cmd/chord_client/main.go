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
	"github.com/CristianoCorona/DistributedSystemsLabs/lab03/internal/filestore"
)

func main() {

	defer setupLogging()()

	log.Println("Parse command line arguments")

	var address, joinAddress string
	var port, joinPort, stabilizationInterval, fixFingerInterval, checkPredecessorInterval, successorCount int
	var nodeID *big.Int // stays nil without -i, so NewNode hashes "<ip>:<port>"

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
	)

	log.Printf("Starting Chord node at %s:%d", address, port)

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

	node.OnPredecessorNotify = func(predecessor chord.NodeRef) {
		moved, err := fs.TransferTo(predecessor.AddressAndPort, func(filename string) bool {
			return !chord.InInterval(predecessor.ID, node.Self.ID, chord.Hash(filename), true)
		})
		if moved > 0 || err != nil {
			log.Printf("Moved %d files to predecessor %s (error: %v)", moved, predecessor.AddressAndPort, err)
		}
	}

	rpcClose, err := startRPCServer(address+":"+strconv.Itoa(port), node, fs)
	if err != nil {
		log.Printf("Starting RPC server: %v", err)
		return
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
		cleanup, err := node.Join(joinNode)
		if err != nil {
			log.Printf("Join failed: %v", err)
			fmt.Println("Join failed:", err)
			return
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
}

func handleCommand(line string, node *chord.Node, filestore *filestore.FileStore) (quit bool) {
	fields := strings.Fields(line)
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

	fmt.Println("Finger Table:")
	for i := 0; i < len(state.FingerTable); {
		finger := state.FingerTable[i]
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
		i = j
	}
}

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
	fmt.Println("File stored successfully on node", successor.AddressAndPort)
}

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
	fmt.Println("File content (stored on node " + successor.NodeInformation() + "):")
	fmt.Println(string(reply.Content))
}

func handleHelp() {
	fmt.Println("Available commands:")
	fmt.Println("  Help - Show this help message")
	fmt.Println("  Lookup <filename> - Look up a file in the Chord network")
	fmt.Println("  StoreFile <filepath> - Store a file in the Chord network")
	fmt.Println("  PrintState - Print the state of the Chord node")
	fmt.Println("  Quit - Quit the client")
}

func printPrompt() {
	fmt.Println("Enter command (type 'Help' for a list of commands):")
	fmt.Print("> ")
}

func parseArguments(
	address *string,
	port *int,
	joinAddress *string,
	joinPort *int,
	stabilizationInterval *int,
	fixFingerInterval *int,
	checkPredecessorInterval *int,
	successorCount *int,
	nodeID **big.Int,
) {
	flag.StringVar(address, "a", "", "Address to listen on (ip address)")
	flag.IntVar(port, "p", -1, "Port to listen on (port number)")
	flag.StringVar(joinAddress, "ja", "", "Address of the existing node to join (ip address)")
	flag.IntVar(joinPort, "jp", -1, "Port of the existing node to join (port number)")
	flag.IntVar(stabilizationInterval, "ts", 0, "Time in milliseconds between stabilization runs [1, 60000]")
	flag.IntVar(fixFingerInterval, "tff", 0, "Time in milliseconds between fix finger runs [1, 60000]")
	flag.IntVar(checkPredecessorInterval, "tcp", 0, "Time in milliseconds between check predecessor runs [1, 60000]")
	flag.IntVar(successorCount, "r", 0, "Number of successors to maintain [1, 32]")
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

func startRPCServer(address string, node *chord.Node, fs *filestore.FileStore) (func() error, error) {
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

	done := make(chan struct{})
	go func() {
		defer close(done)
		for {
			conn, err := listener.Accept()
			if err != nil {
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
