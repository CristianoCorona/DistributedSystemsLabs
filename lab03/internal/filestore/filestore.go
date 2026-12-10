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

type FileStore struct {
	dir   string
	mu    sync.Mutex
	files map[string]struct{}

	transferMu sync.Mutex
}

func NewFileStore(dir string) *FileStore {
	fs := &FileStore{
		dir:   dir,
		files: make(map[string]struct{}),
	}
	os.MkdirAll(dir, os.ModePerm)
	return fs
}

func (fs *FileStore) FileInformation() string {
	fs.mu.Lock()
	defer fs.mu.Unlock()
	info := "Files:\n"
	for filename := range fs.files {
		info += "  " + filename + "\n"
	}
	return info
}

func (fs *FileStore) storeFile(filename string, content []byte) error {
	if !validName(filename) {
		return ErrInvalidName
	}
	log.Printf("Storing file %s in directory %s", filename, fs.dir)
	file, err := os.CreateTemp(fs.dir, filename+"-*")
	if err != nil {
		log.Printf("Error creating temporary file: %v", err)
		return err
	}
	log.Printf("Temporary file created: %s", file.Name())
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

	file.Close()
	err = os.Rename(file.Name(), filepath.Join(fs.dir, filename))
	if err != nil {
		log.Printf("Error renaming temporary file to final filename: %v", err)
		return err
	}
	log.Printf("Successfully stored file %s in directory %s", filename, fs.dir)
	fs.mu.Lock()
	fs.files[filename] = struct{}{}
	fs.mu.Unlock()
	return nil
}

func (fs *FileStore) getFile(filename string) ([]byte, error) {
	if !validName(filename) {
		return nil, ErrInvalidName
	}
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

func (fs *FileStore) removeFile(filename string) error {
	fs.mu.Lock()
	delete(fs.files, filename)
	fs.mu.Unlock()
	return os.Remove(filepath.Join(fs.dir, filename))
}

func (fs *FileStore) TransferTo(address string, shouldMove func(filename string) bool) (moved int, err error) {
	if !fs.transferMu.TryLock() {
		return 0, nil
	}
	defer fs.transferMu.Unlock()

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
