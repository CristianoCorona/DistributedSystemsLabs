package main

import (
	"bufio"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
)

// commandLoop reads commands from stdin until EOF or "Quit".
func (n *Node) commandLoop(in io.Reader) {
	scanner := bufio.NewScanner(in)
	fmt.Print("> ")
	for scanner.Scan() {
		fields := strings.Fields(scanner.Text())
		if len(fields) > 0 {
			cmd, arg := strings.ToLower(fields[0]), strings.Join(fields[1:], " ")
			switch cmd {
			case "lookup", "l":
				n.cmdLookup(arg)
			case "storefile", "s":
				n.cmdStoreFile(arg)
			case "printstate", "p":
				n.cmdPrintState()
			case "quit", "q", "exit":
				return
			default:
				fmt.Println("commands: Lookup <name> | StoreFile <path> | PrintState | Quit")
			}
		}
		fmt.Print("> ")
	}
}

// Lookup <filename>: find the owner of hash(filename) and fetch the file from it.
func (n *Node) cmdLookup(name string) {
	if name == "" {
		fmt.Println("usage: Lookup <filename>")
		return
	}
	key := hashString(name)
	owner, err := n.lookup(key)
	if err != nil {
		fmt.Println("lookup failed:", err)
		return
	}
	fmt.Printf("key   %040x\nowner %s\n", key, owner)

	var reply GetReply
	if err := call(owner.Address, "Get", &GetArgs{Name: name}, &reply); err != nil {
		fmt.Println("could not contact owner:", err)
		return
	}
	if !reply.Found {
		fmt.Printf("%q is not stored on the ring\n", name)
		return
	}
	fmt.Printf("--- %s ---\n%s\n--- end ---\n", name, reply.Content)
}

// StoreFile <path>: read a local file and store it at the owner of hash(basename).
func (n *Node) cmdStoreFile(path string) {
	if path == "" {
		fmt.Println("usage: StoreFile <path>")
		return
	}
	data, err := os.ReadFile(path)
	if err != nil {
		fmt.Println("cannot read file:", err)
		return
	}
	name := filepath.Base(path) // stored and looked up by its file name
	key := hashString(name)
	owner, err := n.lookup(key)
	if err != nil {
		fmt.Println("lookup failed:", err)
		return
	}
	if err := call(owner.Address, "Store", &StoreArgs{Name: name, Content: string(data)}, &Empty{}); err != nil {
		fmt.Println("store failed:", err)
		return
	}
	fmt.Printf("stored %q (key %040x)\nat    %s\n", name, key, owner)
}

// PrintState: own info + files, predecessor, successor list, finger table.
func (n *Node) cmdPrintState() {
	n.mu.Lock()
	self := n.SelfRef
	pred := n.Predecessor
	succs := append([]NodeRef(nil), n.Successors...)
	fingers := append([]NodeRef(nil), n.FingerTable...)
	files := make([]string, 0, len(n.Files))
	for name := range n.Files {
		files = append(files, name)
	}
	n.mu.Unlock()

	fmt.Println("Self:       ", self)
	if pred != nil {
		fmt.Println("Predecessor:", *pred)
	} else {
		fmt.Println("Predecessor: (none)")
	}

	fmt.Printf("Files (%d):\n", len(files))
	for _, name := range files {
		fmt.Printf("  %040x  %s\n", hashString(name), name)
	}

	fmt.Println("Successors:")
	for i, s := range succs {
		if i > 0 && s.Equals(succs[i-1]) {
			continue // skip repeats, as the handout allows
		}
		fmt.Printf("  [%2d] %s\n", i+1, s)
	}

	// Group consecutive equal fingers into ranges: [  1- 97] node
	fmt.Println("Finger table:")
	for i := 1; i <= m; {
		j := i
		for j+1 <= m && fingers[j+1].Equals(fingers[i]) {
			j++
		}
		fmt.Printf("  [%3d-%3d] %s\n", i, j, fingers[i])
		i = j + 1
	}
}