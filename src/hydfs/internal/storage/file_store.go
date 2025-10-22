package storage

import (
	"bytes"
	"fmt"
	"hydfs-g33/hydfs/internal/logging"
	nodeid "hydfs-g33/membership/node"
	"io"
	"os"
	"sync"
	"time"
)

type FileStore struct {
	Paths  *FSPaths               // paths to data directories
	NodeID nodeid.NodeID          // placeholder for membership integration
	Log    *logging.Logger        // logger for operations
	mu     sync.Mutex             // protects fileMu map
	fileMu map[string]*sync.Mutex // fileID -> lock
}

func NewFileStore(paths *FSPaths, nodeID nodeid.NodeID, log *logging.Logger) *FileStore {
	return &FileStore{
		Paths:  paths,
		NodeID: nodeID,
		Log:    log,
		fileMu: make(map[string]*sync.Mutex), // per file lock
	}
}

func (fs *FileStore) lockFile(fileID string) func() {
	fs.mu.Lock()
	m := fs.fileMu[fileID]
	if m == nil {
		m = &sync.Mutex{}
		fs.fileMu[fileID] = m
	}
	fs.mu.Unlock()
	m.Lock()
	return m.Unlock
}

func (fs *FileStore) Create(fileName string, fileID string) error {
	fs.Log.Receive("create", fileID, "", 0)
	path := fs.Paths.ManifestPath(fileID)    // path to manifest.json for this fileID
	if _, err := os.Stat(path); err == nil { // check if manifest already exists
		fs.Log.Done("manifest already exists", fileID, 0, 0)
		return nil
	}
	m := &Manifest{
		FileName: fileName,
		FileID:   fileID,
		Version:  1,
		Ops:      []AppendOp{},
		Created:  time.Now(),
	}
	if err := m.SaveAtomic(path); err != nil { // actually create the manifest file
		return err
	}
	fs.Log.Done("create", fileName, 0, 0)
	return nil
}

func (fs *FileStore) Append(fileName string, fileID string, data []byte, clientID string, clientSeq uint64, opID string, ts time.Time) error {
	fs.Log.Receive("append", fileName, clientID, int64(len(data)))

	// ensure dirs exist
	if err := fs.Paths.EnsureFileDirs(fileID); err != nil {
		return err
	}

	// write chunk files first
	chunkIDs, total, err := WriteChunks(fs.Paths.ChunksDir(fileID), bytes.NewReader(data))
	if err != nil {
		return err
	}

	// TODO: remove locking in favour of per write pending manifest
	// critical section: manifest load -> modify -> save
	unlock := fs.lockFile(fileID)
	defer unlock()

	mPath := fs.Paths.ManifestPath(fileID)
	m, err := LoadManifest(mPath)
	if err != nil {
		return err
	}
	if m == nil {
		return fmt.Errorf("file not found: %s", fileName)
	}

	op := AppendOp{
		ChunkIDs:  chunkIDs,
		Timestamp: ts,
		ClientID:  clientID,
		ClientSeq: clientSeq,
		OpID:      opID,
		TotalSize: total,
	}
	m.AddOp(op)
	m.Version++
	m.SortOps()
	if err := m.SaveAtomic(mPath); err != nil {
		return err
	}
	fs.Log.Done("append", fileName, m.Version, total)
	return nil
}

func (fs *FileStore) Get(fileName string, fileID string, w io.Writer) (int64, error) {
	fs.Log.Receive("get", fileName, "", 0)
	mPath := fs.Paths.ManifestPath(fileID)
	m, err := LoadManifest(mPath)
	if err != nil {
		return 0, err
	}
	if m == nil {
		return 0, fmt.Errorf("file not found: %s", fileName)
	}
	// m.SortOps()
	var total int64
	for _, op := range m.Ops {
		n, err := ReadChunks(fs.Paths.ChunksDir(fileID), op.ChunkIDs, w)
		if err != nil {
			return total, err
		}
		total += n
	}
	fs.Log.Done("get", fileName, m.Version, total)
	return total, nil
}
