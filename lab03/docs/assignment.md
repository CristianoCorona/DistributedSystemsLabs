# Lab 3: Chord

Implement a (secure) simple distributed storage based on Chord

## 1. Introduction

In this lab, you will implement Chord from scratch. To do so, you must first read the paper describing the Chord protocol, algorithms, and implementation, which is available at the following URL: http://www.cs.berkeley.edu/~istoica/papers/2003/chord-ton.pdf. It is important that you read and understand the algorithm in the paper well before you start your implementation.

Chord uses local information and communicates with other peers to find the host (IP address and port) that a given key is mapped to. Applications may then be built on top of this service that Chord provides. In this lab, you will implement a simple distributed storage system from scratch for storing text files on top of Chord.

## 2. Chord Client (Basic part, 10 points)

The Chord client will be a command-line utility which takes the following arguments:

- `-a <String>` = The IP address that the Chord client will bind to, as well as advertise to other nodes. Represented as an ASCII string (e.g., 128.8.126.63). Must be specified.
- `-p <Number>` = The port that the Chord client will bind to and listen on. Represented as a base-10 integer. Must be specified.
- `--ja <String>` = The IP address of the machine running a Chord node. The Chord client will join this node’s ring. Represented as an ASCII string (e.g., 128.8.126.63). Must be specified if `--jp` is specified.
- `--jp <Number>` = The port that an existing Chord node is bound to and listening on. The Chord client will join this node’s ring. Represented as a base-10 integer. Must be specified if `--ja` is specified.
- `--ts <Number>` = The time in milliseconds between invocations of ‘stabilize’. Represented as a base-10 integer. Must be a value in the range of [1,60000].
- `--tff <Number>` = The time in milliseconds between invocations of ‘fix fingers’. Represented as a base-10 integer. Must be a value in the range of [1,60000].
- `--tcp <Number>` = The time in milliseconds between invocations of ‘check predecessor’. Represented as a base-10 integer. Must be a value in the range of [1,60000].
- `-r <Number>` = The number of successors maintained by the Chord client. Represented as a base-10 integer. Must be a value in the range of [1,32].
- `-i <String>` = The identifier (ID) assigned to the Chord client which will override the ID computed by the SHA1 sum of the client’s IP address and port number. If not given, use the hash of the concatenated ip and port "\<ip\>:\<port\>".

An example command to start a new Chord ring is:

```
chord -a 128.8.126.63 -p 4170 --ts 1000 --tff 300 --tcp 1000 -r 4
```

An example command to join an existing Chord ring is:

```
chord -a 128.8.126.63 -p 4171 --ja 128.8.126.63 --jp 4170 --ts 1000 --tff 300 --tcp 1000 -r 4
```

The Chord client will open a TCP socket and listen for incoming connections on port specified by `-p`. If neither `--ja` nor `--jp` is specified, then the Chord client starts a new ring by invoking ‘create’. The Chord client will initialize the successor list and finger table appropriately (i.e., all will point to the client itself). Otherwise, the Chord client joins an existing ring by connecting to the Chord client specified by `--ja` and `--jp` and invoking ‘join’. The initial steps the Chord client takes when joining the network are described in detail in Section IV.E.1 “Node Joins and Stabilization” of the Chord paper.

Periodically, the Chord client will invoke various stabilization routines in order to handle nodes joining and leaving the network. The Chord client will invoke ‘stabilize’, ‘fix fingers’, and ‘check predecessor’ every `--ts`, `--tff`, and `--tcp` milliseconds, respectively.

### 2.1 Commands

The Chord client will handle commands by reading from stdin and writing to stdout. There are three command that the Chord client must support: ‘Lookup’, 'StoreFile', and ‘PrintState’.

- ‘Lookup’ takes as input the name of a file to be searched (e.g., “Hello.txt”). The Chord client takes this string, hashes it to a key in the identifier space, and performs a search for the node that is the successor to the key (i.e., the owner of the key). The Chord client then outputs that node’s identifier, IP address, port, and the contents of the file.
- ‘StoreFile’ takes the location of a file on a local disk, then performs a lookup to find the Chord node to store the file at, then uploading the file to the Chord ring.
- ‘PrintState’ requires no input. The Chord client outputs its local state information at the current time, which consists of:
  1. The Chord client’s own node information and its stored files,
  2. The node information for all nodes in the successor list,
  3. The node information for all nodes in the finger table, where “node information” corresponds to the identifier, IP address, and port for a given node. You may skip printing an entry if it is the same as the previous entry.

### 2.2 Requirements

The following consistency properties must hold to get full points on the basic part:

- The ring topology (predecessor, successors, and finger table) should be maintained correctly in the presence of new node arrivals and node faults (assuming at most a limited number of nodes can die each second).
- Files uploaded to the ring with StoreFile should be accessible with Lookup, except if the owner node dies.

### 2.3 Suggestions

The Chord protocol and algorithms are described thoroughly in the paper. You should carefully read the paper to learn about the design of Chord, prior to starting your own implementation. As you are expected to build your implementation from scratch yourselves, we here give some suggestions for how to design the code.

#### 2.3.1 Code Structure

A good starting point is to represent a Chord node as a Go struct. The following base might be a useful starting point:

```go
// Information needed to indentify and contact a Chord node
type NodeRef struct {
	// Concatenation of ip and port: "<IP>:<Port>"
	Address string
	ID *big.Int
}

// The state of a Chord node
type Node struct {
SelfRef     NodeRef
Successors  []NodeRef
Predecessor *NodeRef
FingerTable []NodeRef

Files       map[string]string
}
```

Here, NodeRef stores the information needed to indentify and contact a node. A node's ID ID should be set by the -i CLI flag if specified, or otherwise to the SHA-1 hash of the concatenated ip and port "\<ip\>:\<port\>".

We recommend using 1-indexing for the finger table, to follow the notation in the paper. This means you have to allocate one extra entry and never use index 0.

Nodes should be able to contact each other using the address stored in NodeRef. We recommend each node to run a goroutine to listen for incoming connections (e.g., using a TCP listener) and handle incoming requests. For each incoming connection, the node should read a request, execute the corresponding operation, and send back a reply. To simplify communication, it can be useful to implement a synchronous helper function that hides the underlying network communication and allows remote operations to be invoked in an RPC-like manner. For example:

```go
func call(address string, method string, request interface{}, reply interface{}) error
```

Some key functions to implement from the paper are: find_successor(id), create(), join(n'), stabilize(), notify(n'), fix_fingers(), check_predecessor(). As described in the paper (Figure 6), stabilize, check_predecessor, and fix_fingers should all run periodically. We recommend starting a separate goroutine for each one of these three functions.

#### 2.3.2 Iterative Lookup

As discussed in the paper, there are two ways to implement the protocol: iteratively or recursively. Figure 5 in the paper presents the “find successor” function using a recursive implementation. However, we recommend an iterative approach, as it is usually easier to implement well. Then, each node responds to requests using only its local knowledge, for example suggesting another node to contact (instead of contacting it itself as in the recursive approach). The following pseudocode presents an iterative implementation of Figure 5 from the paper.

```
// Ask node n to find the successor of id or a better node to continue the search with
n.find_successor(id)
    if (id ∈ (n, successor])
        return true, successor;
    else
        return false, closest_preceding_node(id);

// Search the local table for the highest predecessor of id
n.closest_preceding_node(id)
    for i = m, m-1, ... 1
        if (finger[i] ∈ (n,id))
            return finger[i];
    return successor;

// Find the successor of id
find(id, start)
    found, nextNode = false, start;
    i = 0
    while not found and i < maxSteps
        found, nextNode = nextNode.find_successor(id);
        i += 1
    if found
        return nextNode;
    else
        report error;
```

#### 2.3.3 Hashing

We recommend using the sha1 hash algorithm available in the Go standard library (crypto/sha1), which returns a 160-bit value. This means the finger table should have 160 entries. Values of 160 bits are too large for normal integers, and the type big.Int from math/big can be useful for getting around this. Here is an example of how to hash a string, such as a node address:

```go
func hashString(input string) *big.Int {
    hasher := sha1.New()
    hasher.Write([]byte(input))
    return new(big.Int).SetBytes(hasher.Sum(nil))
}
```

Another helpful code snippet is the following, which calculates the address that a finger table entry should point at (using 1-based indexing).

```go
const m = 160 // Keysize in bits, from the paper's notation
var two = big.NewInt(2)
var hashMod = new(big.Int).Exp(two, big.NewInt(m), nil)

func jump(id *big.Int, fingerEntry int) *big.Int {
    fingerEntryMinus1 := big.NewInt(int64(fingerEntry) - 1)
    jump := new(big.Int).Exp(two, fingerEntryMinus1, nil)
    sum := new(big.Int).Add(id, jump)

    return new(big.Int).Mod(sum, hashMod)
}
```

Finally, the following function is essential (and easy to mess up) for checking if a certain value is within a range on the ring (accounting for its circular nature). If inclusive is true, it tests if value is in (start,end], and otherwise it tests if it is in (start, end).

```go
func between(value, start, end *big.Int, inclusive bool) bool {
    if end.Cmp(start) > 0 {
        return (start.Cmp(value) < 0 && value.Cmp(end) < 0) || (inclusive && value.Cmp(end) == 0)
    } else {
        return start.Cmp(value) < 0 || value.Cmp(end) < 0 || (inclusive && value.Cmp(end) == 0)
    }
}
```

## 3. Robust File Storage (Bonus part, up to 2 extra points)

The basic Chord implementation is not very robust. For example, if a node crashes, all its stored files are lost.

In this part, you should add fault-tolerant file storage. If a file is uploaded to the Chord ring, it should remain accessible through Lookup as long as the Chord ring is connected, even in the presence of node failures.

## 4. Merging Chord and Kademlia (Bonus part, up to 6 extra points)

Kademlia is another foundational peer-to-peer distributed hash table, aiming to outperform Chord. It replaces the finger table of Chord with a (conceptually similar) 160-entry routing table based on a novel XOR distance. Then it uses a modified lookup algorithm which runs several queries concurrently to reduce latency. In this bonus part, you will merge ideas from Kademlia into your Chord implementation, and evaluate its performance.

First, read the Kademlia paper (https://pdos.csail.mit.edu/~petar/papers/maymounkov-kademlia-lncs.pdf) to understand the protocol. Then, create a clone of your Chord implementation where you incorporate ideas from Kademlia. There are several ways to do this (some good, many bad), but an interesting one is to use Chord ownership with Kademlia routing. Keep the Chord rule for file ownership (the next node on the ring owns the file) and replace the Chord finger table with the k-buckets from in Kademlia, that organizes other NodeInfo based on their XOR distance. Then, modify Lookup to work as described in the Kademlia paper to find a node with close XOR distance. However, as file ownership is not based on XOR distance, the found node might not be the file owner. Therefore, after the Kademlia-style lookup, you should do a small linear search through predecessors or successors to find the actual file owner.

When the implementation is finished, experimentally compare the performance of your original Chord and the Kademlia-like version, for example comparing the number of iterations needed for lookups, the lookup latency, or resource usage. Some interesting questions include:

- How large is the local search at the end of each lookup? Is it guaranteed to be a small search, or can it require many iterations?
- Is it a good idea to merge Chord and Kademlia this way? What advantages and problems are there?
- Are there some simple additions to improve the performance of the merged implementation?

## 5. Moving to Cloud (up to 2 extra bonus points)

Deploy Chord in a cloud environment, such as AWS EC2. You should use a containerization tool such as Docker to simplify deployment. Chord nodes should be able to run on different machines.

## 6. Grading

When presenting the lab, you must be able to show at least 8 clients on the screen at once. We recommend a tool where you can split your terminal, such as Tmux, and a setup where you can start and kill individual nodes easily. We will ask you to start the nodes one by one, to kill some of them interactively, restart them again, and so on. So, make sure you know how to do this before the review session. For the advanced (Kademlia) part, don't forget to prepare some measurements of the implementations.
