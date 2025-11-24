package leader

import (
	"bufio"
	"log"
	"os"
	"path/filepath"
)

type Source struct {
	SourceFileDir  string
	SourceFileName string
	InputRate      int // in tuples per second
}

func NewSource(sourceFileDir, sourceFileName string, inputRate int) *Source {

	// Construct source file path and read from it
	sourceFilePath := filepath.Join(sourceFileDir, sourceFileName)
	// Log file path constructed
	log.Printf("Source file path: %s", sourceFilePath)

	f, err := os.Open(sourceFilePath)
	if err != nil {
		log.Fatalf("failed to open source file %q: %v", sourceFilePath, err)
	}

	// Print len of file lines
	scanner := bufio.NewScanner(f)
	i := 0
	for scanner.Scan() {
		_ = scanner.Text()
		// log.Printf("line %d: %q", i, line)
		i++
	}
	log.Printf("Source file %q has %d lines", sourceFilePath, i)

	if err := scanner.Err(); err != nil {
		log.Fatalf("failed to read source file %q: %v", sourceFilePath, err)
	}

	_ = f.Close()

	return &Source{
		SourceFileDir:  sourceFileDir,
		SourceFileName: sourceFileName,
		InputRate:      inputRate,
	}
}
