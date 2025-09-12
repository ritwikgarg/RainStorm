package main

import (
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"testing"
)

const (
	groundTruthDir = "../ground_truth" // Contains vm1_truth.log .. vm10_truth.log
	outputDir      = "../output"       // Contains timestamped subfolders with logs
	numVMs         = 10
)

// Define a flag for category (frequent/infrequent/rare)
var category = flag.String("category", "frequent", "Category of logs to compare (frequent, infrequent, rare)")

func TestCompareGroundTruthWithOutput(t *testing.T) {
	// Parse flags (only if not already parsed)
	if !flag.Parsed() {
		flag.Parse()
	}

	// Find latest timestamped folder inside outputDir
	subfolders, err := os.ReadDir(outputDir)
	if err != nil {
		t.Fatalf("Failed to read outputDir: %v", err)
	}
	if len(subfolders) == 0 {
		t.Fatalf("No subfolders found inside outputDir")
	}

	var folderNames []string
	for _, f := range subfolders {
		if f.IsDir() {
			folderNames = append(folderNames, f.Name())
		}
	}
	if len(folderNames) == 0 {
		t.Fatalf("No timestamped folders found inside outputDir")
	}

	sort.Strings(folderNames)
	latestFolder := folderNames[len(folderNames)-1]

	// Add category folder inside the latest folder
	outputPath := filepath.Join(outputDir, latestFolder)

	t.Logf("Using latest output folder: %s", outputPath)

	for i := 1; i <= numVMs; i++ {
		vmID := strconv.Itoa(i)

		t.Run("VM"+vmID, func(t *testing.T) {
			// Use category folder in ground truth path
			gtFile := filepath.Join(groundTruthDir, *category, "vm"+vmID+"_truth.log")
			outFile := filepath.Join(outputPath,
				"fa25-cs425-33"+fmt.Sprintf("%02d", i)+"_cs_illinois_edu_9000.log")

			// Read ground truth
			gtBytes, err := os.ReadFile(gtFile)
			if err != nil {
				t.Fatalf("Failed to read ground truth file %s: %v", gtFile, err)
			}
			gtLines := strings.Split(strings.TrimSpace(string(gtBytes)), "\n")

			// Read output file
			outBytes, err := os.ReadFile(outFile)
			if err != nil {
				t.Fatalf("Failed to read output file %s: %v", outFile, err)
			}
			outLines := strings.Split(strings.TrimSpace(string(outBytes)), "\n")

			// Compare line counts
			if len(gtLines) != len(outLines) {
				t.Errorf("VM %d: expected %d lines, got %d lines", i, len(gtLines), len(outLines))
			}

			// Compare content line by line
			minLines := len(gtLines)
			if len(outLines) < minLines {
				minLines = len(outLines)
			}

			for j := 0; j < minLines; j++ {
				if strings.TrimSpace(gtLines[j]) != strings.TrimSpace(outLines[j]) {
					t.Errorf("VM %d, line %d: expected '%s', got '%s'", i, j+1, gtLines[j], outLines[j])
				}
			}
		})
	}
}
