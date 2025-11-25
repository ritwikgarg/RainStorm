//package main
//
//import (
//	"io"
//	"os"
//)
//
//func main() {
//	// Copy stdin → stdout
//	_, err := io.Copy(os.Stdout, os.Stdin)
//	if err != nil {
//		os.Exit(1)
//	}
//}


// --------------
package main

import (
	"bufio"
	"fmt"
	"os"
)

func main() {
	reader := bufio.NewScanner(os.Stdin)

	// Keeps waiting for input forever
	for reader.Scan() {
		line := reader.Text()

		// Process the line (here: echo)
		fmt.Println(line)
	}

	// Normally only triggered if stdin is closed
	if err := reader.Err(); err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		os.Exit(1)
	}
}


package main

import (
    "bufio"
    "encoding/json"
    "io"
    "log"
    "os"
    "rainstorm-g33/rainstorm/core"
)

type Tuple struct {
	ID    TupleID `json:"id"` // This ID indicates the origin of the tuple
	Key   string  `json:"key"`
	Value []byte  `json:"value"`
}

func main() {
    log.SetFlags(0)
    reader := bufio.NewScanner(os.Stdin)
    enc := json.NewEncoder(os.Stdout)

    for reader.Scan() {
        var in core.Tuple
        if err := json.Unmarshal(reader.Bytes(), &in); err != nil {
            log.Printf("invalid input tuple JSON: %v", err)
            continue // or os.Exit(1)
        }

        // ---- Application-specific logic ----
        // Example: filter by pattern, or change key, or transform value.

        // Example: filter; if we drop, just continue without writing anything.
        if !shouldKeep(in) {
            continue
        }

        out := in // start by copying
        out.Key, out.Value = transform(in)

        // Could emit multiple tuples for splits: just call enc.Encode(&outX) multiple times.
        if err := enc.Encode(&out); err != nil {
            log.Printf("failed to write output tuple: %v", err)
            // consider continuing vs exiting
        }
    }

    if err := reader.Err(); err != nil && err != io.EOF {
        log.Printf("stdin read error: %v", err)
    }
}