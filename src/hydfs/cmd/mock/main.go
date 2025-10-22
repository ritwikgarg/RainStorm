package main

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"time"

	"hydfs-g33/hydfs/internal/logging"
	"hydfs-g33/hydfs/internal/storage"
	ids "hydfs-g33/hydfs/internal/utils"
	nodeid "hydfs-g33/membership/node"
)

// ---- util: op id for testing ----
func computeOpID(fileID, clientID string, seq uint64, ts time.Time, dataSummary []byte) string {
	h := sha256.New()
	h.Write([]byte(fileID))
	h.Write([]byte{0})
	h.Write([]byte(clientID))
	h.Write([]byte{0})
	var b [8]byte
	for i := 0; i < 8; i++ {
		b[7-i] = byte(seq >> (8 * i))
	}
	h.Write(b[:])
	ns := ts.UnixNano()
	for i := 0; i < 8; i++ {
		b[7-i] = byte(uint64(ns) >> (8 * i))
	}
	h.Write(b[:])
	if len(dataSummary) > 0 {
		h.Write(dataSummary)
	}
	return hex.EncodeToString(h.Sum(nil))
}
func smallFingerprint(p []byte) []byte {
	if len(p) <= 64 {
		return p
	}
	return append(append([]byte{}, p[:32]...), p[len(p)-32:]...)
}

// ---- argv parser that supports global flags anywhere and filters them out ----
type parsedCLI struct {
	cmd     string   // create | append | get
	subArgs []string // args for the subcommand only (globals stripped)
	base    string   // -base
	logPath string   // -log
}

func parseCLI(argv []string) (parsedCLI, error) {
	out := parsedCLI{base: "./hydfs_data"}
	if len(argv) == 0 {
		return out, fmt.Errorf("usage: mock <create|append|get> [global flags] [subcommand flags]")
	}

	// First pass: find subcommand (first occurrence)
	subIdx := -1
	for i, a := range argv {
		if a == "create" || a == "append" || a == "get" {
			subIdx = i
			out.cmd = a
			break
		}
	}
	if subIdx == -1 {
		return out, fmt.Errorf("missing subcommand (create|append|get)")
	}

	// Second pass: parse globals both before and after subcommand,
	// while building filtered subArgs (no globals in there).
	for i := 0; i < len(argv); i++ {
		a := argv[i]

		// skip the subcommand token itself
		if i == subIdx {
			continue
		}

		// handle globals wherever they appear
		if a == "-base" {
			if i+1 >= len(argv) {
				return out, fmt.Errorf("-base requires a value")
			}
			out.base = argv[i+1]
			i++
			continue
		}
		if a == "-log" {
			if i+1 >= len(argv) {
				return out, fmt.Errorf("-log requires a value")
			}
			out.logPath = argv[i+1]
			i++
			continue
		}

		// everything after the subcommand that isn't a global goes to subArgs
		if i > subIdx {
			out.subArgs = append(out.subArgs, a)
		}
		// anything before subcommand that isn't a recognized global is ignored
	}
	return out, nil
}

func must(err error) {
	if err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		os.Exit(2)
	}
}

func main() {
	if len(os.Args) < 2 {
		fmt.Println("usage: mock <create|append|get> [global flags] [subcommand flags]")
		os.Exit(1)
	}
	cli, err := parseCLI(os.Args[1:])
	must(err)

	paths, err := storage.NewFSPaths(cli.base)
	must(err)

	logPath := cli.logPath
	if logPath == "" {
		_ = os.MkdirAll(cli.base, 0755)
		logPath = filepath.Join(cli.base, "node.log")
	}
	ep, _ := nodeid.ParseStringToEndpoint("127.0.0.1:8000")
	nodeID := nodeid.New(ep)

	lg := logging.NewLogger(nodeID, logPath)
	fs := storage.NewFileStore(paths, nodeID, lg)

	switch cli.cmd {
	case "create":
		createCmd(fs, cli.subArgs)
	case "append":
		appendCmd(fs, cli.subArgs)
	case "get":
		getCmd(fs, cli.subArgs)
	default:
		fmt.Println("unknown command:", cli.cmd)
		os.Exit(1)
	}
}

func createCmd(fs *storage.FileStore, args []string) {
	fsFlags := flag.NewFlagSet("create", flag.ExitOnError)
	fileName := fsFlags.String("file", "", "logical file name (e.g., /user/alice/data.txt)")
	must(fsFlags.Parse(args))
	if *fileName == "" {
		fsFlags.Usage()
		fmt.Fprintln(os.Stderr, "create: -file is required")
		os.Exit(1)
	}

	fileID := ids.FileIDHex(*fileName)
	must(fs.Paths.EnsureFileDirs(fileID))

	mPath := fs.Paths.ManifestPath(fileID)
	m := &storage.Manifest{
		FileID:   fileID,
		FileName: *fileName,
		Version:  1,
		Ops:      []storage.AppendOp{},
		Created:  time.Now(),
	}
	must(m.SaveAtomic(mPath))
	fmt.Printf("created file: name=%q id=%s\n", *fileName, fileID)
}

func appendCmd(fs *storage.FileStore, args []string) {
	fsFlags := flag.NewFlagSet("append", flag.ExitOnError)
	fileName := fsFlags.String("file", "", "logical file name")
	clientID := fsFlags.String("client", "cli-1", "client id")
	seq := fsFlags.Uint64("seq", 1, "client sequence")
	dataStr := fsFlags.String("data", "", "data literal (ignored if -in is set)")
	inPath := fsFlags.String("in", "", "read data from file path")
	useNow := fsFlags.Bool("now", true, "use current time for timestamp")
	must(fsFlags.Parse(args))

	if *fileName == "" {
		fsFlags.Usage()
		fmt.Fprintln(os.Stderr, "append: -file is required")
		os.Exit(1)
	}

	var data []byte
	var err error
	if *inPath != "" {
		data, err = os.ReadFile(*inPath)
		must(err)
	} else {
		data = []byte(*dataStr)
	}

	ts := time.Unix(0, 0)
	if *useNow {
		ts = time.Now()
	}

	fileID := ids.FileIDHex(*fileName)
	must(fs.Paths.EnsureFileDirs(fileID))

	opID := computeOpID(fileID, *clientID, *seq, ts, smallFingerprint(data))
	err = fs.Append(*fileName, fileID, data, *clientID, *seq, opID, ts)
	must(err)

	fmt.Printf("append ok: file=%q id=%s client=%s seq=%d bytes=%d op=%s\n",
		*fileName, fileID, *clientID, *seq, len(data), opID[:16])
}

func getCmd(fs *storage.FileStore, args []string) {
	fsFlags := flag.NewFlagSet("get", flag.ExitOnError)
	fileName := fsFlags.String("file", "", "logical file name")
	outPath := fsFlags.String("out", "", "write output to file (default stdout)")
	must(fsFlags.Parse(args))

	if *fileName == "" {
		fsFlags.Usage()
		fmt.Fprintln(os.Stderr, "get: -file is required")
		os.Exit(1)
	}

	fileID := ids.FileIDHex(*fileName)

	var out io.Writer = os.Stdout
	var buf *bytes.Buffer
	if *outPath != "" && *outPath != "-" {
		buf = &bytes.Buffer{}
		out = buf
	}

	n, err := fs.Get(*fileName, fileID, out)
	must(err)

	if buf != nil {
		must(os.WriteFile(*outPath, buf.Bytes(), 0644))
	}

	fmt.Fprintf(os.Stderr, "[get finished] file=%q id=%s bytes=%d\n", *fileName, fileID, n)
}
