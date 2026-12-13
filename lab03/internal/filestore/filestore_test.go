package filestore

import (
	"errors"
	"net"
	"net/rpc"
	"testing"
)

func TestValidName(t *testing.T) {
	for name, want := range map[string]bool{
		"hello.txt":   true,
		".hidden":     true,
		"":            false,
		".":           false,
		"..":          false,
		"../x":        false,
		"a/b.txt":     false,
		"/etc/passwd": false,
	} {
		if got := validName(name); got != want {
			t.Errorf("validName(%q) = %v, want %v", name, got, want)
		}
	}
}

func TestStoreGetRemove(t *testing.T) {
	fs := NewFileStore(t.TempDir())
	if err := fs.storeFile("a.txt", []byte("hello")); err != nil {
		t.Fatal(err)
	}
	got, _, err := fs.getFile("a.txt")
	if err != nil || string(got) != "hello" {
		t.Fatalf("getFile = %q, %v", got, err)
	}
	if err := fs.removeFile("a.txt"); err != nil {
		t.Fatal(err)
	}
	if _, _, err := fs.getFile("a.txt"); err == nil {
		t.Fatal("getFile after removeFile: want an error")
	}
	if err := fs.storeFile("../escape.txt", nil); !errors.Is(err, ErrInvalidName) {
		t.Fatalf("storeFile with a path: got %v, want ErrInvalidName", err)
	}
}

// role returns the role of a stored file, failing the test if it is missing.
func role(t *testing.T, fs *FileStore, filename string) Role {
	t.Helper()
	_, r, err := fs.getFile(filename)
	if err != nil {
		t.Fatalf("getFile(%q): %v", filename, err)
	}
	return r
}

func TestReplicaNeverOverwritesPrimary(t *testing.T) {
	fs := NewFileStore(t.TempDir())
	if err := fs.storeFile("a.txt", []byte("owner")); err != nil {
		t.Fatal(err)
	}
	stored, err := fs.storeReplica("a.txt", []byte("stale"))
	if err != nil || stored {
		t.Fatalf("storeReplica over a primary = %v, %v; want false, nil", stored, err)
	}
	got, r, _ := fs.getFile("a.txt")
	if string(got) != "owner" || r != Primary {
		t.Fatalf("after storeReplica: %q (%v), want the primary unchanged", got, r)
	}
}

func TestStoreFilePromotesReplica(t *testing.T) {
	fs := NewFileStore(t.TempDir())
	if _, err := fs.storeReplica("a.txt", []byte("v1")); err != nil {
		t.Fatal(err)
	}
	if r := role(t, fs, "a.txt"); r != Replica {
		t.Fatalf("role = %v, want replica", r)
	}
	// A handover to us (or a client's StoreFile) makes it primary.
	if err := fs.storeFile("a.txt", []byte("v2")); err != nil {
		t.Fatal(err)
	}
	if r := role(t, fs, "a.txt"); r != Primary {
		t.Fatalf("role = %v, want primary", r)
	}
}

func TestPromoteReplicas(t *testing.T) {
	fs := NewFileStore(t.TempDir())
	fs.storeReplica("mine.txt", []byte("x"))
	fs.storeReplica("theirs.txt", []byte("y"))
	promoted := fs.PromoteReplicas(func(filename string) bool { return filename == "mine.txt" })
	if promoted != 1 {
		t.Fatalf("promoted %d, want 1", promoted)
	}
	if role(t, fs, "mine.txt") != Primary || role(t, fs, "theirs.txt") != Replica {
		t.Fatal("only mine.txt should have been promoted")
	}
}

func TestDemoteKeepsNewerPrimary(t *testing.T) {
	fs := NewFileStore(t.TempDir())
	fs.storeFile("a.txt", []byte("v1"))
	sent := contentHash([]byte("v1"))
	fs.storeFile("a.txt", []byte("v2")) // a newer version arrives during the handover
	fs.demote("a.txt", sent)
	if role(t, fs, "a.txt") != Primary {
		t.Fatal("a newer version must stay primary after the handover of the old one")
	}
	fs.demote("a.txt", contentHash([]byte("v2")))
	if role(t, fs, "a.txt") != Replica {
		t.Fatal("demote with the current hash must make it a replica")
	}
}

// serve starts an RPC server for fs on a free localhost port and returns its
// address. The listener is closed at the end of the test.
func serve(t *testing.T, fs *FileStore) string {
	t.Helper()
	server := rpc.NewServer()
	if err := RegisterRPC(server, fs); err != nil {
		t.Fatal(err)
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { listener.Close() })
	go func() {
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			go server.ServeConn(conn)
		}
	}()
	return listener.Addr().String()
}

// TestReplicationAndHandover runs the whole life of a file across three
// stores connected by real RPCs: owner A replicates to B and C; a node P
// joins before A and the file is handed over to it, A keeping a replica.
func TestReplicationAndHandover(t *testing.T) {
	a, b, c, p := NewFileStore(t.TempDir()), NewFileStore(t.TempDir()), NewFileStore(t.TempDir()), NewFileStore(t.TempDir())
	addrA, addrB, addrC, addrP := serve(t, a), serve(t, b), serve(t, c), serve(t, p)
	a.ReplicaTargets = func() []string { return []string{addrB, addrC} }
	p.ReplicaTargets = func() []string { return []string{addrA, addrB} }

	// StoreFile on A replicates synchronously to both successors.
	reply := StoreFileReply{}
	args := StoreFileArgs{Filename: "f.txt", Content: []byte("data")}
	client, err := rpc.Dial("tcp", addrA)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	if err := client.Call("FileStore.StoreFile", &args, &reply); err != nil {
		t.Fatal(err)
	}
	if reply.Replicas != 2 {
		t.Fatalf("replicas = %d, want 2", reply.Replicas)
	}
	if role(t, b, "f.txt") != Replica || role(t, c, "f.txt") != Replica {
		t.Fatal("B and C should hold replicas")
	}

	// A file that only reached A (no replication yet) is repaired by the
	// periodic anti-entropy, which sends only what is missing.
	a.storeFile("g.txt", []byte("late"))
	if sent := a.SyncReplicas(); sent != 2 {
		t.Fatalf("SyncReplicas sent %d, want 2 (g.txt to B and C)", sent)
	}
	if sent := a.SyncReplicas(); sent != 0 {
		t.Fatalf("second SyncReplicas sent %d, want 0", sent)
	}

	// P joins as A's predecessor and owns f.txt now: A hands it over and
	// keeps a replica.
	moved, err := a.TransferTo(addrP, func(filename string) bool { return filename == "f.txt" })
	if err != nil || moved != 1 {
		t.Fatalf("TransferTo = %d, %v; want 1, nil", moved, err)
	}
	if role(t, p, "f.txt") != Primary {
		t.Fatal("P should hold f.txt as primary")
	}
	if role(t, a, "f.txt") != Replica {
		t.Fatal("A should keep f.txt as a replica after the handover")
	}
}
