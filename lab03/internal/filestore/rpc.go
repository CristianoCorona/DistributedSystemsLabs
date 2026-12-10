package filestore

// This file exposes the store to other nodes through net/rpc, under the
// name "FileStore". The client registers it on the same rpc.Server as the
// Chord RPCs ("Node"), so each node listens on a single port.

import (
	"net/rpc"
)

// StoreFileArgs carries a file to store: a plain name (no path) and its content.
type StoreFileArgs struct {
	Filename string
	Content  []byte
}

// StoreFileReply is empty: success is a nil error.
type StoreFileReply struct {
}

// GetFileArgs names the file to read.
type GetFileArgs struct {
	Filename string
}

// GetFileReply carries the file content.
type GetFileReply struct {
	Content []byte
}

// FileStoreRPC wraps FileStore for net/rpc, which requires every exported
// method of a registered value to have the RPC signature.
type FileStoreRPC struct {
	fs *FileStore
}

// StoreFile stores a file sent by a client (StoreFile command) or by a node
// handing files over to us (TransferTo).
func (fsRPC *FileStoreRPC) StoreFile(args *StoreFileArgs, reply *StoreFileReply) error {
	err := fsRPC.fs.storeFile(args.Filename, args.Content)
	if err != nil {
		return err
	}
	return nil
}

// GetFile returns a stored file, for the Lookup command. An error (for
// example "file does not exist") reaches the caller as the RPC error text.
func (fsRPC *FileStoreRPC) GetFile(args *GetFileArgs, reply *GetFileReply) error {
	content, err := fsRPC.fs.getFile(args.Filename)
	if err != nil {
		return err
	}
	reply.Content = content
	return nil
}

// RegisterRPC registers the store's RPCs with server under "FileStore".
func RegisterRPC(server *rpc.Server, fs *FileStore) error {
	return server.RegisterName("FileStore", &FileStoreRPC{fs: fs})

}
