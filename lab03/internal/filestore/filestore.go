// Package filestore keeps the files a Chord node stores, on the local disk. It
// knows nothing about the ring: the client decides which node a file goes to
// (by looking up the hash of its name), which files to hand over or promote
// when the ring changes, and which nodes hold the replicas (ReplicaTargets);
// this package stores, reads, lists, replicates and moves files.
//
// Robust storage (bonus 3, paper §V.A "replicate the data associated with a
// key at the k nodes succeeding the key"): every file has one primary copy,
// on the node that owns its key, and one replica on each node of the owner's
// successor list (-r). When the owner dies, its successor becomes the owner
// of the key and already has the file: it promotes its replica to primary.
package filestore

import (
	"crypto/sha1"
	"encoding/hex"
	"errors"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/CristianoCorona/DistributedSystemsLabs/lab03/internal/chord"
)

// ErrInvalidName is returned for a file name that is not a plain name.
var ErrInvalidName = errors.New("invalid file name")

// validName reports whether filename is a plain name that stays inside the
// store's directory: no separator, not "." or "..", not empty.
func validName(filename string) bool {
	return filename != "" && filename != "." && filename != ".." &&
		filename == filepath.Base(filename)
}

// Role says why this node holds a file.
type Role int

const (
	// Primary: this node owns the file's key. It answers for the file and
	// keeps the replicas on its successors up to date.
	Primary Role = iota
	// Replica: a backup copy for the owner, which is one of our predecessors.
	// It becomes Primary if the owner dies and the key falls to us.
	Replica
)

// String returns the role as printed by PrintState and Lookup.
func (r Role) String() string {
	if r == Primary {
		return "primary"
	}
	return "replica"
}

// entry is what the store knows about one stored file.
type entry struct {
	role Role
	// hash is the SHA-1 of the content, in hex. Replication compares it with
	// the successor's (ListFiles) to send only the files that are missing
	// or out of date there, instead of every file at every round.
	hash string
}

// replicaWait bounds how long a StoreFile waits for its replicas before it
// answers. It must stay well below chord's RPC timeout (500 ms), or the
// caller of StoreFile would give up before we answer. A replica that is not
// confirmed in time is not lost: the periodic replication sends it again.
const replicaWait = 250 * time.Millisecond

// FileStore is the set of files stored on this node, primaries and replicas.
// On disk there is a single file per name whatever its role: changing role
// (promote, demote) only changes the map, it never rewrites the file.
type FileStore struct {
	dir string     // one directory per node, so nodes started from the same directory never share files
	mu  sync.Mutex // protects files: RPCs, periodic tasks and PrintState run in different goroutines
	// files lists the names stored by this process, with their role. It is
	// the source of truth for what this node serves: a file left in dir by
	// an earlier run is not served, because this node may no longer hold it.
	files map[string]entry

	// writeMu serialises the writes (store a primary, store a replica):
	// each one decides from the current role whether to write, and that
	// decision must not be overtaken by another write of the same name
	// before it is done (a replica must never overwrite a newer primary).
	// Writes are rare, so one lock for the whole store is enough.
	writeMu sync.Mutex

	transferMu sync.Mutex // allows one TransferTo at a time (see TransferTo)

	// ReplicaTargets returns the addresses ("ip:port") that should hold a
	// replica of our primaries: our successor list, without ourselves. The
	// client sets it before the RPC server starts (it reads the Chord node,
	// which this package does not know); nil means "no replication".
	ReplicaTargets func() []string
}

// NewFileStore returns an empty store that keeps its files in dir, creating
// the directory if needed.
func NewFileStore(dir string) *FileStore {
	fs := &FileStore{
		dir:   dir,
		files: make(map[string]entry),
	}
	os.MkdirAll(dir, os.ModePerm)
	return fs
}

// FileInformation lists the stored file names and their role, for PrintState.
func (fs *FileStore) FileInformation() string {
	fs.mu.Lock()
	defer fs.mu.Unlock()
	info := "Files:\n"
	for filename, e := range fs.files {
		info += "  " + filename + " (" + e.role.String() + ")\n"
	}
	return info
}

// contentHash is the SHA-1 of content in hex, the version stamp of a file.
func contentHash(content []byte) string {
	sum := sha1.Sum(content)
	return hex.EncodeToString(sum[:])
}

// storeFile stores content under filename as a primary copy: the client's
// StoreFile, or a node handing the file over to us because we own its key
// now. A replica of the same name is overwritten and promoted. It does not
// replicate: the RPC handler does that once the file is stored.
func (fs *FileStore) storeFile(filename string, content []byte) error {
	fs.writeMu.Lock()
	defer fs.writeMu.Unlock()
	return fs.write(filename, content, Primary)
}

// storeReplica stores content under filename as a replica, unless this node
// already holds the file as primary: then the owner's copy wins and the
// replica is dropped (this happens during a handover, when the new owner
// replicates back to us before we have demoted our copy). It reports
// whether it wrote the file.
func (fs *FileStore) storeReplica(filename string, content []byte) (stored bool, err error) {
	fs.writeMu.Lock()
	defer fs.writeMu.Unlock()
	fs.mu.Lock()
	e, exists := fs.files[filename]
	fs.mu.Unlock()
	if exists && e.role == Primary {
		return false, nil
	}
	return true, fs.write(filename, content, Replica)
}

// write stores content under filename with the given role, atomically: the
// content goes to a temporary file in the same directory, which is then
// renamed over the final name. rename is atomic within a file system, so a
// concurrent getFile sees either the old file or the new one, never a
// half-written one (the same pattern as the Lab 01 filestore and MapReduce's
// output files). The caller holds writeMu.
func (fs *FileStore) write(filename string, content []byte, role Role) error {
	// The name comes from the network: without this check, "../x" would
	// write outside the store's directory (path traversal).
	if !validName(filename) {
		return ErrInvalidName
	}
	log.Printf("Storing file %s as %s in directory %s", filename, role, fs.dir)
	// Same directory as the final file: rename is only atomic (and only
	// works) within one file system. "*" is replaced by a random string.
	file, err := os.CreateTemp(fs.dir, filename+"-*")
	if err != nil {
		return err
	}
	// Runs on every path. After a successful rename the temporary name no
	// longer exists and Remove fails harmlessly; on an error path it deletes
	// the partial file.
	defer func() {
		file.Close()
		os.Remove(file.Name())
	}()
	if _, err := file.Write(content); err != nil {
		return err
	}
	file.Close() // flush and release the descriptor before the rename
	if err := os.Rename(file.Name(), filepath.Join(fs.dir, filename)); err != nil {
		return err
	}
	// Registered only once the file is complete on disk, so getFile never
	// serves a name whose content is not there yet.
	fs.mu.Lock()
	fs.files[filename] = entry{role: role, hash: contentHash(content)}
	fs.mu.Unlock()
	return nil
}

// getFile returns the content and role of a stored file, os.ErrNotExist if
// this node does not store it, or ErrInvalidName for a name that is not a
// plain name. Replicas are served too: right after the owner dies, the
// lookup already lands on its successor, which may not have promoted its
// replica yet (it does so when its new predecessor notifies it).
func (fs *FileStore) getFile(filename string) ([]byte, Role, error) {
	if !validName(filename) {
		return nil, 0, ErrInvalidName
	}
	// The lock only covers the map; the disk read below runs without it, so
	// a slow read does not block other requests.
	fs.mu.Lock()
	e, exists := fs.files[filename]
	fs.mu.Unlock()
	if !exists {
		return nil, 0, os.ErrNotExist
	}
	content, err := os.ReadFile(filepath.Join(fs.dir, filename))
	if err != nil {
		return nil, 0, err
	}
	return content, e.role, nil
}

// removeFile forgets a file and deletes it from disk. The name is removed
// from the map first, so the node stops serving it before the file is gone.
func (fs *FileStore) removeFile(filename string) error {
	fs.mu.Lock()
	delete(fs.files, filename)
	fs.mu.Unlock()
	return os.Remove(filepath.Join(fs.dir, filename))
}

// listFiles returns every stored name with its version, for the ListFiles
// RPC that replication uses to see what a successor already has.
func (fs *FileStore) listFiles() map[string]FileVersion {
	fs.mu.Lock()
	defer fs.mu.Unlock()
	list := make(map[string]FileVersion, len(fs.files))
	for filename, e := range fs.files {
		list[filename] = FileVersion{Hash: e.hash, Primary: e.role == Primary}
	}
	return list
}

// primaries returns the names and hashes of the files we hold as primary.
func (fs *FileStore) primaries() map[string]string {
	fs.mu.Lock()
	defer fs.mu.Unlock()
	list := make(map[string]string)
	for filename, e := range fs.files {
		if e.role == Primary {
			list[filename] = e.hash
		}
	}
	return list
}

// PromoteReplicas turns into primaries the replicas for which owned returns
// true, and returns how many it promoted. The client calls it when our
// predecessor notifies us, with owned = "the key is in (predecessor, us]":
// if we hold a replica of such a key, its owner (a node between our old and
// our new predecessor) has died, the key is ours now, and from now on we
// keep its replicas up to date. No disk write: only the role changes.
func (fs *FileStore) PromoteReplicas(owned func(filename string) bool) (promoted int) {
	fs.mu.Lock()
	defer fs.mu.Unlock()
	for filename, e := range fs.files {
		if e.role == Replica && owned(filename) {
			e.role = Primary
			fs.files[filename] = e
			promoted++
		}
	}
	return promoted
}

// demote turns a primary into a replica, but only if its content is still
// the one we handed over (hash): a client may have stored a newer version
// here in the meantime, and that one must not silently lose its primary role.
func (fs *FileStore) demote(filename, hash string) {
	fs.mu.Lock()
	defer fs.mu.Unlock()
	if e, ok := fs.files[filename]; ok && e.role == Primary && e.hash == hash {
		e.role = Replica
		fs.files[filename] = e
	}
}

// TransferTo hands over to the node at address every primary for which
// shouldMove returns true, and returns how many it handed over. The client
// calls it when our predecessor notifies us, with shouldMove = "the key is no
// longer in (predecessor, us]": those keys belong to the predecessor now (a
// node that joined, or a node that came back), and a Lookup would look for
// them there.
//
// With replication the file is not deleted here but DEMOTED to replica: we
// are the new owner's successor, so we are exactly one of the nodes that
// must keep a copy. Each file is sent first and demoted only after the
// receiver has confirmed: if the transfer fails half way, the file stays
// primary here and the next Notify, one stabilize interval later, retries.
func (fs *FileStore) TransferTo(address string, shouldMove func(filename string) bool) (moved int, err error) {
	// Notify can fire again while a transfer is still running. TryLock lets
	// a second call return at once instead of queueing up, and avoids sending
	// the same file twice in parallel; the running transfer, or the next
	// Notify, does the work.
	if !fs.transferMu.TryLock() {
		return 0, nil
	}
	defer fs.transferMu.Unlock()

	// Pick the names under the lock (inside primaries), then send them
	// without it: the RPCs can take up to the RPC timeout each, and
	// StoreFile/GetFile must not wait for them. Replicas never move: they
	// are not ours to hand over.
	for filename, hash := range fs.primaries() {
		if !shouldMove(filename) {
			continue
		}
		content, _, err := fs.getFile(filename)
		if err != nil {
			return moved, fmt.Errorf("reading %s: %w", filename, err)
		}
		args := StoreFileArgs{Filename: filename, Content: content}
		if err := chord.Call(address, "FileStore.StoreFile", &args, &StoreFileReply{}); err != nil {
			return moved, fmt.Errorf("sending %s to %s: %w", filename, address, err)
		}
		fs.demote(filename, hash)
		moved++
	}
	return moved, nil
}

// replicateFile sends one file as a replica to every target in parallel and
// waits for the confirmations, at most replicaWait. It returns how many
// targets confirmed in time. The sends that are still running when the wait
// ends go on in the background; whatever they fail to do is redone by the
// periodic replication.
func replicateFile(targets []string, filename string, content []byte) (confirmed int) {
	if len(targets) == 0 {
		return 0
	}
	// Buffered, so a send that finishes after we stopped waiting does not
	// block forever on a channel nobody reads.
	results := make(chan error, len(targets))
	for _, target := range targets {
		go func(target string) {
			args := StoreFileArgs{Filename: filename, Content: content}
			err := chord.Call(target, "FileStore.StoreReplica", &args, &StoreFileReply{})
			if err != nil {
				log.Printf("Replicating %s to %s: %v", filename, target, err)
			}
			results <- err
		}(target)
	}
	timeout := time.After(replicaWait)
	for range targets {
		select {
		case err := <-results:
			if err == nil {
				confirmed++
			}
		case <-timeout:
			return confirmed
		}
	}
	return confirmed
}

// targets returns the current replica targets, or none if ReplicaTargets is
// not set.
func (fs *FileStore) targets() []string {
	if fs.ReplicaTargets == nil {
		return nil
	}
	return fs.ReplicaTargets()
}

// SyncReplicas makes sure that every target holds an up-to-date replica of
// each of our primaries (anti-entropy). For each target it asks for the list
// of files it holds, with their hashes (ListFiles, one RPC), and sends only
// the primaries that are missing there or have a different content. In a
// stable ring this costs one small RPC per successor and sends nothing.
//
// This is what repairs replication after the successor list changes: a node
// that joined right after us, a successor that died and was replaced by the
// next one, a node that restarted with an empty store, a promoted replica
// whose new successors have no copy yet, or a StoreFile whose synchronous
// replication timed out. Comparing with the target's actual content, rather
// than remembering what we sent, covers all of these without extra state.
func (fs *FileStore) SyncReplicas() (sent int) {
	ours := fs.primaries()
	if len(ours) == 0 {
		return 0
	}
	for _, target := range fs.targets() {
		reply := ListFilesReply{}
		if err := chord.Call(target, "FileStore.ListFiles", &ListFilesArgs{}, &reply); err != nil {
			// Probably dead: stabilize will drop it from the successor list.
			continue
		}
		for filename, hash := range ours {
			// Skip a file the target already has with the same content, or
			// holds as primary: then it is the owner (a handover to it is
			// under way) and would ignore our replica anyway.
			if theirs, ok := reply.Files[filename]; ok && (theirs.Hash == hash || theirs.Primary) {
				continue
			}
			content, role, err := fs.getFile(filename)
			if err != nil || role != Primary {
				continue // removed or demoted since we listed it
			}
			args := StoreFileArgs{Filename: filename, Content: content}
			if err := chord.Call(target, "FileStore.StoreReplica", &args, &StoreFileReply{}); err != nil {
				log.Printf("Replicating %s to %s: %v", filename, target, err)
				break // the target stopped answering: try it again next round
			}
			sent++
		}
	}
	return sent
}

// StartReplication runs SyncReplicas every interval (the client passes --ts,
// so replication follows changes of the successor list as fast as stabilize
// discovers them). The returned function stops the ticker; like the Chord
// tickers, the goroutine then stays blocked until the process exits.
func (fs *FileStore) StartReplication(interval time.Duration) (stop func()) {
	ticker := time.NewTicker(interval)
	go func() {
		for range ticker.C {
			if sent := fs.SyncReplicas(); sent > 0 {
				log.Printf("Sent %d replicas to successors", sent)
			}
		}
	}()
	return ticker.Stop
}
