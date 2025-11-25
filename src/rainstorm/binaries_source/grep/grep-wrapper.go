package grep

import (
	"bufio"
	"encoding/csv"
	"encoding/json"
	"fmt"
	"os"
	"strings"
)

type TupleID struct {
	Stage     int    `json:"stage"`
	TaskIndex int    `json:"task_index"`
	Seq       uint64 `json:"seq"`
}

type Tuple struct {
	ID    TupleID `json:"id"`
	Key   string  `json:"key"`
	Value []byte  `json:"value"`
}

func main() {

	if len(os.Args) < 3 {
		fmt.Fprintf(os.Stderr, "Usage: %s <pattern> <column-index>\n", os.Args[0])
		os.Exit(1)
	}

	// pattern to look for in the entire CSV line
	pattern := os.Args[1]

	// which CSV column to extract from matched line
	colIndex := atoiOrExit(os.Args[2])

	sc := bufio.NewScanner(os.Stdin)

	for sc.Scan() {
		line := sc.Text()

		// -------- 1. Decode JSON Tuple --------
		var t Tuple
        fmt.Fprintln(os.Stderr, "[DEBUG] input line:", line)
		if err := json.Unmarshal([]byte(line), &t); err != nil {
			continue
		}
        fmt.Fprintln(os.Stderr, "[DEBUG] unmarshall output:", t)

		csvLine := string(t.Value) // convert []byte CSV to string

		// -------- 2. Perform grep on FULL CSV line --------
		if !strings.Contains(csvLine, pattern) {
			continue
		}

		// -------- 3. Decode CSV into columns --------
		r := csv.NewReader(strings.NewReader(csvLine))
		record, err := r.Read()
		if err != nil {
			continue
		}

		if colIndex < 0 || colIndex >= len(record) {
			continue
		}

		colValue := record[colIndex]

		// -------- 4. Build output tuple --------
		out := Tuple{
			ID:    t.ID,
			Key:   colValue, // extracted column becomes key
			Value: t.Value,  // original CSV stays unchanged
		}

		// -------- 5. Emit JSON --------
		b, _ := json.Marshal(out)
		fmt.Println(string(b))
	}
}

func atoiOrExit(s string) int {
	var x int
	_, err := fmt.Sscanf(s, "%d", &x)
	if err != nil {
		fmt.Fprintf(os.Stderr, "invalid column index: %s\n", s)
		os.Exit(1)
	}
	return x
}
