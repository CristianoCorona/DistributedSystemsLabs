package filestore

// This file exposes the store to other nodes through net/rpc, under the
// name "FileStore". The client registers it on the same rpc.Server as the
// Chord RPCs ("Node"), so each node listens on a single port.

import (
	"net/rpc"
)

// StoreFileArgs carries a file to store: a plain name (no path) and its
// content. StoreFile and StoreReplica take the same arguments.
type StoreFileArgs struct {
	Filename string
	Content  []byte
}

// StoreFileReply reports, for StoreFile, how many successors confirmed a
// replica before the reply was sent. StoreReplica leaves it at zero.
type StoreFileReply struct {
	Replicas int
}

// GetFileArgs names the file to read.
type GetFileArgs struct {
	Filename string
}

// GetFileReply carries the file content, and whether it came from a replica
// (the owner has died and its successor has not promoted the copy yet).
type GetFileReply struct {
	Content     []byte
	FromReplica bool
}

// ListFilesArgs is empty: net/rpc requires an argument value anyway.
type ListFilesArgs struct {
}

// FileVersion describes one stored file for replication: the SHA-1 of its
// content and whether the node holds it as primary.
type FileVersion struct {
	Hash    string
	Primary bool
}

// ListFilesReply lists every file a node stores, by name.
type ListFilesReply struct {
	Files map[string]FileVersion
}

// FileStoreRPC wraps FileStore for net/rpc, which requires every exported
// method of a registered value to have the RPC signature.
type FileStoreRPC struct {
	fs *FileStore
}

// StoreFile stores a file as primary, sent by a client (StoreFile command)
// or by a node handing the file over to us (TransferTo), then replicates it
// to our successors before answering. The reply waits for the replicas (at
// most replicaWait) so that, in the normal case, the file is already safe
// from the owner's crash when the StoreFile command prints its result.
func (fsRPC *FileStoreRPC) StoreFile(args *StoreFileArgs, reply *StoreFileReply) error {
	if err := fsRPC.fs.storeFile(args.Filename, args.Content); err != nil {
		return err
	}
	reply.Replicas = replicateFile(fsRPC.fs.targets(), args.Filename, args.Content)
	return nil
}

// StoreReplica stores a replica sent by the file's owner. It is not
// replicated further: only the owner sends replicas, to its own successors.
func (fsRPC *FileStoreRPC) StoreReplica(args *StoreFileArgs, reply *StoreFileReply) error {
	_, err := fsRPC.fs.storeReplica(args.Filename, args.Content)
	return err
}

// GetFile returns a stored file, primary or replica, for the Lookup command.
// An error (for example "file does not exist") reaches the caller as the RPC
// error text.
func (fsRPC *FileStoreRPC) GetFile(args *GetFileArgs, reply *GetFileReply) error {
	content, role, err := fsRPC.fs.getFile(args.Filename)
	if err != nil {
		return err
	}
	reply.Content = content
	reply.FromReplica = role == Replica
	return nil
}

// ListFiles returns the names and versions of all stored files, so that an
// owner can send us only the replicas we miss (see SyncReplicas).
func (fsRPC *FileStoreRPC) ListFiles(args *ListFilesArgs, reply *ListFilesReply) error {
	reply.Files = fsRPC.fs.listFiles()
	return nil
}

// RegisterRPC registers the store's RPCs with server under "FileStore".
func RegisterRPC(server *rpc.Server, fs *FileStore) error {
	return server.RegisterName("FileStore", &FileStoreRPC{fs: fs})
}
