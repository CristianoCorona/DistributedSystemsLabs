package filestore

import (
	"net/rpc"
)

type StoreFileArgs struct {
	Filename string
	Content  []byte
}

type StoreFileReply struct {
}

type GetFileArgs struct {
	Filename string
}

type GetFileReply struct {
	Content []byte
}

type FileStoreRPC struct {
	fs *FileStore
}

func (fsRPC *FileStoreRPC) StoreFile(args *StoreFileArgs, reply *StoreFileReply) error {
	err := fsRPC.fs.storeFile(args.Filename, args.Content)
	if err != nil {
		return err
	}
	return nil
}

func (fsRPC *FileStoreRPC) GetFile(args *GetFileArgs, reply *GetFileReply) error {
	content, err := fsRPC.fs.getFile(args.Filename)
	if err != nil {
		return err
	}
	reply.Content = content
	return nil
}

func RegisterRPC(server *rpc.Server, fs *FileStore) error {
	return server.RegisterName("FileStore", &FileStoreRPC{fs: fs})

}
