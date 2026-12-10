// Package filestore keeps the files a Chord node owns, on the local disk. It
// knows nothing about the ring: the client decides which node a file goes to
// (by looking up the hash of its name) and which files to hand over when the
// ring changes; this package only stores, reads, lists and removes files.
package filestore

import (
	"errors"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"sync"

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

// FileStore is the set of files stored on this node.
type FileStore struct {
	dir string     // one directory per node, so nodes started from the same directory never share files
	mu  sync.Mutex // protects files: RPCs and the client's PrintState run in different goroutines
	// files lists the names stored by this process. It is the source of truth
	// for what this node serves: a file left in dir by an earlier run is not
	// served, because this node may no longer own its key.
	files map[string]struct{}

	transferMu sync.Mutex // allows one TransferTo at a time (see TransferTo)
}

// NewFileStore returns an empty store that keeps its files in dir, creating
// the directory if needed.
func NewFileStore(dir string) *FileStore {
	fs := &FileStore{
		dir:   dir,
		files: make(map[string]struct{}),
	}
	os.MkdirAll(dir, os.ModePerm)
	return fs
}

// FileInformation lists the stored file names, for PrintState.
func (fs *FileStore) FileInformation() string {
	fs.mu.Lock()
	defer fs.mu.Unlock()
	info := "Files:\n"
	for filename := range fs.files {
		info += "  " + filename + "\n"
	}
	return info
}

// storeFile writes content under filename, atomically: the content goes to a
// temporary file in the same directory, which is then renamed over the final
// name. rename is atomic within a file system, so a concurrent getFile sees
// either the old file or the new one, never a half-written one (the same
// pattern as the Lab 01 filestore and MapReduce's output files). Storing a
// name that exists replaces it.
func (fs *FileStore) storeFile(filename string, content []byte) error {
	// The name comes from the network: without this check, "../x" would
	// write outside the store's directory (path traversal).
	if !validName(filename) {
		return ErrInvalidName
	}
	log.Printf("Storing file %s in directory %s", filename, fs.dir)
	// Same directory as the final file: rename is only atomic (and only
	// works) within one file system. "*" is replaced by a random string, so
	// two concurrent stores of the same name do not share a temporary file.
	file, err := os.CreateTemp(fs.dir, filename+"-*")
	if err != nil {
		log.Printf("Error creating temporary file: %v", err)
		return err
	}
	log.Printf("Temporary file created: %s", file.Name())
	// Runs on every path. After a successful rename the temporary name no
	// longer exists and Remove fails harmlessly; on an error path it deletes
	// the partial file.
	defer func() {
		log.Printf("Cleaning up temporary file: %s", file.Name())
		file.Close()
		os.Remove(file.Name())
	}()

	_, err = file.Write(content)
	if err != nil {
		log.Printf("Error writing to temporary file: %v", err)
		return err
	}
	log.Printf("Successfully wrote to temporary file: %s", file.Name())

	file.Close() // flush and release the descriptor before the rename
	err = os.Rename(file.Name(), filepath.Join(fs.dir, filename))
	if err != nil {
		log.Printf("Error renaming temporary file to final filename: %v", err)
		return err
	}
	log.Printf("Successfully stored file %s in directory %s", filename, fs.dir)
	// Registered only once the file is complete on disk, so getFile never
	// serves a name whose content is not there yet.
	fs.mu.Lock()
	fs.files[filename] = struct{}{}
	fs.mu.Unlock()
	return nil
}

// getFile returns the content of a stored file, os.ErrNotExist if this node
// does not store it, or ErrInvalidName for a name that is not a plain name.
func (fs *FileStore) getFile(filename string) ([]byte, error) {
	if !validName(filename) {
		return nil, ErrInvalidName
	}
	// The lock only covers the map; the disk read below runs without it, so
	// a slow read does not block other requests.
	fs.mu.Lock()
	_, exists := fs.files[filename]
	fs.mu.Unlock()
	if !exists {
		return nil, os.ErrNotExist
	}
	filePath := filepath.Join(fs.dir, filename)
	if _, err := os.Stat(filePath); os.IsNotExist(err) {
		return nil, err
	}
	content, err := os.ReadFile(filePath)
	if err != nil {
		return nil, err
	}
	return content, nil
}

// removeFile forgets a file and deletes it from disk. The name is removed
// from the map first, so the node stops serving it before the file is gone.
func (fs *FileStore) removeFile(filename string) error {
	fs.mu.Lock()
	delete(fs.files, filename)
	fs.mu.Unlock()
	return os.Remove(filepath.Join(fs.dir, filename))
}

// TransferTo moves to the node at address every stored file for which
// shouldMove returns true, and returns how many it moved. The client calls it
// when our predecessor notifies us, with shouldMove = "the key is no longer in
// (predecessor, us]": those keys belong to the predecessor now (a node that
// joined, or a node that came back), and a Lookup would look for them there.
//
// Each file is sent first and deleted locally only after the receiver has
// confirmed: if the transfer fails half way, the file stays here (at worst it
// exists twice for a while), it is never lost. It stops at the first error;
// the next Notify, one stabilize interval later, retries what is left.
func (fs *FileStore) TransferTo(address string, shouldMove func(filename string) bool) (moved int, err error) {
	// Notify can fire again while a transfer is still running. TryLock lets
	// a second call return at once instead of queueing up, and avoids sending
	// the same file twice in parallel; the running transfer, or the next
	// Notify, does the work.
	if !fs.transferMu.TryLock() {
		return 0, nil
	}
	defer fs.transferMu.Unlock()

	// Pick the names under the lock, then send them without it: the RPCs can
	// take up to the RPC timeout each, and StoreFile/GetFile must not wait
	// for them.
	fs.mu.Lock()
	var toMove []string
	for filename := range fs.files {
		if shouldMove(filename) {
			toMove = append(toMove, filename)
		}
	}
	fs.mu.Unlock()

	for _, filename := range toMove {
		content, err := fs.getFile(filename)
		if err != nil {
			return moved, fmt.Errorf("reading %s: %w", filename, err)
		}
		args := StoreFileArgs{Filename: filename, Content: content}
		if err := chord.Call(address, "FileStore.StoreFile", &args, &StoreFileReply{}); err != nil {
			return moved, fmt.Errorf("sending %s to %s: %w", filename, address, err)
		}
		if err := fs.removeFile(filename); err != nil {
			return moved, fmt.Errorf("removing %s after the transfer: %w", filename, err)
		}
		moved++
	}
	return moved, nil
}
