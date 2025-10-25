package storage

import (
	"fmt"
	"hydfs-g33/hydfs/logging"
	ids "hydfs-g33/hydfs/utils"
	nodeid "hydfs-g33/membership/node"
	"io"
	"os"
	"path/filepath"
	"sync"
	"time"
)

type FileOpResult struct {
	FileName  string    `json:"file_name"`
	FileID    string    `json:"file_id"`
	Version   uint64    `json:"version"`
	Bytes     int64     `json:"bytes"`
	OpID      string    `json:"op_id"`
	Timestamp time.Time `json:"timestamp"`
	ClientID  string    `json:"client_id"`
	ClientSeq uint64    `json:"client_seq"`
}

type GetResult struct {
	FileName string `json:"file_name"`
	FileID   string `json:"file_id"`
	Version  uint64 `json:"version"`
	Bytes    int64  `json:"bytes"`
}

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

func (fs *FileStore) Create(fileName string, r io.Reader, clientID string, clientSeq uint64, ts time.Time) (*FileOpResult, error) {
	fileID := ids.FileIDHex(fileName)

	// checks if file already exists, if so, no-op
	ok, err := fs.Paths.FileDirsExist(fileID)
	if err == nil {
		fs.Log.Done("file already exists", fileID, 0, 0)
		return nil, os.ErrExist
	}
	if ok {
		return nil, os.ErrExist
	}

	// create the file directory
	if err := fs.Paths.CreateFileDirs(fileID); err != nil {
		fs.Log.Done("file dir creation failed", fileID, 0, 0)
		return nil, err
	}

	fs.Log.Receive("create", fileID, "", 0)
	manifestPath := fs.Paths.ManifestPath(fileID)    // path to manifest.json for this fileID
	if _, err := os.Stat(manifestPath); err == nil { // check if manifest already exists
		fs.Log.Done("manifest file already exists", fileID, 0, 0)
		return nil, os.ErrExist
	}

	m := &Manifest{
		FileName:   fileName,
		FileID:     fileID,
		Version:    1,
		Ops:        []AppendOp{},
		Created:    time.Now(),
		LastUpdate: time.Now(),
	}

	if err := m.NewManifest(manifestPath); err != nil { // actually create the manifest file
		return nil, err
	}

	res, err := fs.Append(fileName, r, clientID, clientSeq, ts)
	if err != nil {
		return nil, err
	}

	fs.Log.Done("create", fileName, res.Version, res.Bytes)
	return res, nil
}

func (fs *FileStore) Append(fileName string, r io.Reader, clientID string, clientSeq uint64, ts time.Time) (*FileOpResult, error) {
	fileID := ids.FileIDHex(fileName)
	fs.Log.Receive("append", fileName, clientID, 0) // log the size

	// ensure dirs exist
	ok, err := fs.Paths.FileDirsExist(fileID)
	if err != nil {
		fs.Log.Done("file dir does not exist", fileID, 0, 0)
		return nil, os.ErrNotExist
	}
	if !ok {
		return nil, os.ErrNotExist
	}

	manifestPath := fs.Paths.ManifestPath(fileID)
	if _, err := os.Stat(manifestPath); err != nil { // check if manifest already exists
		fs.Log.Done("manifest file doesn't exist", fileID, 0, 0)
		return nil, os.ErrNotExist
	}

	// write chunk files first
	chunkIDs, total, err := WriteChunks(fs.Paths.ChunksDir(fileID), r)
	if err != nil {
		return nil, err
	}

	// TODO: remove locking in favour of per write pending manifest
	// critical section: manifest load -> modify -> save
	unlock := fs.lockFile(fileID)
	defer unlock()

	m, err := LoadManifest(manifestPath)
	if err != nil {
		return nil, err
	}
	if m == nil {
		return nil, fmt.Errorf("manifest file not found: %s", fileName)
	}

	opID := ids.AppendOpID(fileID, clientID, clientSeq, ts, chunkIDs)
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
	m.LastUpdate = time.Now()
	m.SortOps()

	if err := m.NewManifest(manifestPath); err != nil {
		return nil, err
	}
	fs.Log.Done("append", fileName, m.Version, total)

	return &FileOpResult{
		FileName:  fileName,
		FileID:    fileID,
		Version:   m.Version,
		Bytes:     total,
		OpID:      opID,
		Timestamp: ts,
		ClientID:  clientID,
		ClientSeq: clientSeq,
	}, nil
}

func (fs *FileStore) GetFile(fileName string, fileID string, w io.Writer) (*GetResult, error) {

	fs.Log.Receive("get", fileName, "", 0)

	// checks if file exists, if not, no-op
	ok, err := fs.Paths.FileDirsExist(fileID)
	if err != nil {
		fs.Log.Done("file dir does not exist", fileID, 0, 0)
		return nil, os.ErrNotExist
	}
	if !ok {
		return nil, os.ErrNotExist
	}

	manifestPath := fs.Paths.ManifestPath(fileID)    // path to manifest.json for this fileID
	if _, err := os.Stat(manifestPath); err != nil { // check if manifest already exists
		fs.Log.Done("manifest file does not exist", fileID, 0, 0)
		return nil, os.ErrNotExist
	}

	mPath := fs.Paths.ManifestPath(fileID)
	m, err := LoadManifest(mPath)
	if err != nil {
		return nil, err
	}
	if m == nil {
		return nil, fmt.Errorf("manifest file not found: %s", fileName)
	}
	// m.SortOps()
	var total int64
	for _, op := range m.Ops {
		n, err := ReadChunks(fs.Paths.ChunksDir(fileID), op.ChunkIDs, w)
		if err != nil {
			return nil, err
		}
		total += n
	}
	fs.Log.Done("get", fileName, m.Version, total)

	return &GetResult{
		FileName: fileName,
		FileID:   fileID,
		Version:  m.Version,
		Bytes:    total,
	}, nil
}

func (fs *FileStore) GetManifest(fileName string) (*Manifest, error) {
	fileID := ids.FileIDHex(fileName)
	manifestPath := fs.Paths.ManifestPath(fileID)
	m, err := LoadManifest(manifestPath)
	if err != nil {
		return nil, err
	}
	if m == nil {
		return nil, fmt.Errorf("manifest file not found: %s", fileName)
	}
	fs.Log.Done("get manifest", fileName, m.Version, 0)
	return m, nil
}

// storage/file_store_local.go
func (fs *FileStore) CreateLocalFile(localFileName string, r io.Reader) error {
	fs.Log.Receive("create local file", localFileName, "", 0)
	localFilePath := fs.Paths.LocalFilePath(localFileName)

	// ensure parent dir exists
	if err := os.MkdirAll(filepath.Dir(localFilePath), 0o755); err != nil {
		return err
	}

	f, err := os.Create(localFilePath)
	if err != nil {
		return err
	}
	defer f.Close()

	n, err := io.Copy(f, r) // copy INTO the file
	fs.Log.Done("create local file", localFileName, 0, n)
	return err
}
