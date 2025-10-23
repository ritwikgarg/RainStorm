package storage

import (
	"fmt"
	"os"
	"path/filepath"
)

// FSPaths defines the directory layout for all stored files.
type FSPaths struct {
	BaseDir  string // root directory for HyDFS data
	FilesDir string // baseDir/files/
}

// NewFSPaths creates the base directory and ensures the "files" folder exists.
func NewFSPaths(baseDir string) (*FSPaths, error) {
	filesDir := filepath.Join(baseDir, "files")
	for _, dir := range []string{baseDir, filesDir} {
		if err := os.MkdirAll(dir, 0755); err != nil {
			return nil, fmt.Errorf("create dir %s: %w", dir, err)
		}
	}
	return &FSPaths{
		BaseDir:  baseDir,
		FilesDir: filesDir,
	}, nil
}

// FileDir returns the directory path for a specific fileID.
func (p *FSPaths) FileDir(fileID string) string {
	return filepath.Join(p.FilesDir, fileID) // baseDir/files/<fileID>
}

// ManifestPath returns the path to manifest.json for a file.
func (p *FSPaths) ManifestPath(fileID string) string {
	return filepath.Join(p.FileDir(fileID), "manifest.json") // baseDir/files/<fileID>/manifest.json
}

// TempManifestPath returns the temp path used for atomic manifest writes.
func (p *FSPaths) TempManifestPath(fileID string) string {
	return p.ManifestPath(fileID) + ".tmp" // baseDir/files/<fileID>/manifest.json.tmp
}

// ChunksDir returns the chunks directory for a specific fileID.
func (p *FSPaths) ChunksDir(fileID string) string {
	return filepath.Join(p.FileDir(fileID), "chunks") // baseDir/files/<fileID>/chunks
}

// ChunkPath returns the full path to a chunk file.
func (p *FSPaths) ChunkPath(fileID, chunkID string) string {
	return filepath.Join(p.ChunksDir(fileID), chunkID) + ".bin" // baseDir/files/<fileID>/chunks/<chunkID>.bin
}

// EnsureFileDirs ensures that the directory for a specific fileID and its chunks exist.
// Is called when creating a new file or before appending.
func (p *FSPaths) EnsureFileDirs(fileID string) error {
	fileDir := p.FileDir(fileID)
	chunksDir := p.ChunksDir(fileID)
	for _, dir := range []string{fileDir, chunksDir} {
		if err := os.MkdirAll(dir, 0755); err != nil {
			return fmt.Errorf("create dir %s: %w", dir, err)
		}
	}
	return nil
}
