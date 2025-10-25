package storage

import (
	"fmt"
	"os"
	"path/filepath"
)

// FSPaths defines the directory layout for all stored files.
type FSPaths struct {
	HyDFSDir string // root directory for HyDFS data
	FilesDir string // hyDFSDir/files/
	LocalDir string // sibling to hyDFSDir for local files
}

// NewFSPaths creates the base directory and ensures the "files" folder exists.
func NewFSPaths(hyDFSDir string, localDir string) (*FSPaths, error) {
	filesDir := filepath.Join(hyDFSDir, "files")

	// Check if directories already exist, if they do, delete them and recreate else just create them
	if _, err := os.Stat(hyDFSDir); err == nil {
		if err := os.RemoveAll(hyDFSDir); err != nil {
			return nil, fmt.Errorf("error in remove dir %s: %w", hyDFSDir, err)
		}
	}
	if _, err := os.Stat(localDir); err == nil {
		if err := os.RemoveAll(localDir); err != nil {
			return nil, fmt.Errorf("error in remove dir %s: %w", localDir, err)
		}
	}

	for _, dir := range []string{hyDFSDir, filesDir, localDir} {
		if err := os.MkdirAll(dir, 0755); err != nil {
			return nil, fmt.Errorf("create dir %s: %w", dir, err)
		}
	}
	return &FSPaths{
		HyDFSDir: hyDFSDir,
		FilesDir: filesDir,
		LocalDir: localDir,
	}, nil
}

// LocalFilePath returns the full path for a local file.
func (p *FSPaths) LocalFilePath(localFileName string) string {
	return filepath.Join(p.LocalDir, localFileName)
}

// FileDir returns the directory path for a specific fileID.
func (p *FSPaths) FileDir(fileID string) string {
	return filepath.Join(p.FilesDir, fileID) // hyDFSDir/files/<fileID>
}

// ManifestPath returns the path to manifest.json for a file.
func (p *FSPaths) ManifestPath(fileID string) string {
	return filepath.Join(p.FileDir(fileID), "manifest.json") // hyDFSDir/files/<fileID>/manifest.json
}

// TempManifestPath returns the temp path used for atomic manifest writes.
func (p *FSPaths) TempManifestPath(fileID string) string {
	return p.ManifestPath(fileID) + ".tmp" // hyDFSDir/files/<fileID>/manifest.json.tmp
}

// ChunksDir returns the chunks directory for a specific fileID.
func (p *FSPaths) ChunksDir(fileID string) string {
	return filepath.Join(p.FileDir(fileID), "chunks") // hyDFSDir/files/<fileID>/chunks
}

// ChunkPath returns the full path to a chunk file.
func (p *FSPaths) ChunkPath(fileID, chunkID string) string {
	return filepath.Join(p.ChunksDir(fileID), chunkID) + ".bin" // hyDFSDir/files/<fileID>/chunks/<chunkID>.bin
}

// FileDirsExist checks whether the file and chunks directories exist.
// Returns true only if both directories already exist.
func (p *FSPaths) FileDirsExist(fileID string) (bool, error) {
	fileDir := p.FileDir(fileID)
	chunksDir := p.ChunksDir(fileID)

	for _, dir := range []string{fileDir, chunksDir} {
		info, err := os.Stat(dir)
		if err != nil {
			if os.IsNotExist(err) {
				return false, err // missing dir
			}
			return false, fmt.Errorf("stat dir %s: %w", dir, err)
		}
		if !info.IsDir() {
			return false, fmt.Errorf("%s exists but is not a directory", dir)
		}
	}
	return true, nil
}

// CreateFileDirs creates the file and chunks directories for the given fileID.
// It does not check if they already exist.
func (p *FSPaths) CreateFileDirs(fileID string) error {
	fileDir := p.FileDir(fileID)
	chunksDir := p.ChunksDir(fileID)
	for _, dir := range []string{fileDir, chunksDir} {
		if err := os.MkdirAll(dir, 0755); err != nil {
			return fmt.Errorf("create dir %s: %w", dir, err)
		}
	}
	return nil
}
