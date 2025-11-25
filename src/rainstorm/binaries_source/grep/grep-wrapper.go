// package grep
//
// import (
// 	"bufio"
// 	"encoding/csv"
// 	"encoding/json"
// 	"fmt"
// 	"os"
// 	"strings"
// )
//
// type TupleID struct {
// 	Stage     int    `json:"stage"`
// 	TaskIndex int    `json:"task_index"`
// 	Seq       uint64 `json:"seq"`
// }
//
// type Tuple struct {
// 	ID    TupleID `json:"id"`
// 	Key   string  `json:"key"`
// 	Value []byte  `json:"value"`
// }
//
// func main() {
//
// 	if len(os.Args) < 3 {
// 		fmt.Fprintf(os.Stderr, "Usage: %s <pattern> <column-index>\n", os.Args[0])
// 		os.Exit(1)
// 	}
//
// 	// pattern to look for in the entire CSV line
// 	pattern := os.Args[1]
//
// 	// which CSV column to extract from matched line
// 	colIndex := atoiOrExit(os.Args[2])
//
// 	sc := bufio.NewScanner(os.Stdin)
//
// 	for sc.Scan() {
// 		line := sc.Text()
//
// 		// -------- 1. Decode JSON Tuple --------
// 		var t Tuple
//         fmt.Fprintln(os.Stderr, "[DEBUG] input line:", line)
// 		if err := json.Unmarshal([]byte(line), &t); err != nil {
// 			continue
// 		}
//         fmt.Fprintln(os.Stderr, "[DEBUG] unmarshall output:", t)
//
// 		csvLine := string(t.Value) // convert []byte CSV to string
//
// 		// -------- 2. Perform grep on FULL CSV line --------
// 		if !strings.Contains(csvLine, pattern) {
// 			continue
// 		}
//
// 		// -------- 3. Decode CSV into columns --------
// 		r := csv.NewReader(strings.NewReader(csvLine))
// 		record, err := r.Read()
// 		if err != nil {
// 			continue
// 		}
//
// 		if colIndex < 0 || colIndex >= len(record) {
// 			continue
// 		}
//
// 		colValue := record[colIndex]
//
// 		// -------- 4. Build output tuple --------
// 		out := Tuple{
// 			ID:    t.ID,
// 			Key:   colValue, // extracted column becomes key
// 			Value: t.Value,  // original CSV stays unchanged
// 		}
//
// 		// -------- 5. Emit JSON --------
// 		b, _ := json.Marshal(out)
// 		fmt.Println(string(b))
// 	}
// }
//
// func atoiOrExit(s string) int {
// 	var x int
// 	_, err := fmt.Sscanf(s, "%d", &x)
// 	if err != nil {
// 		fmt.Fprintf(os.Stderr, "invalid column index: %s\n", s)
// 		os.Exit(1)
// 	}
// 	return x
// }


package main

import (
	"bufio"
	"encoding/csv"
	"encoding/json"
	"encoding/base64"
	"fmt"
	"log"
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

var logger *log.Logger

func init() {
	// Log file path — change if needed
	f, err := os.OpenFile("/home/mp4/grep-wrapper.log",
		os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0644)

	if err != nil {
		// Fall back to stderr ONLY if log file fails
		logger = log.New(os.Stderr, "[grep-wrapper] ", log.LstdFlags)
		logger.Println("Failed to open log file:", err)
		return
	}

	logger = log.New(f, "[grep-wrapper] ", log.LstdFlags)
}

func main() {

	if len(os.Args) < 3 {
		fmt.Fprintf(os.Stderr, "Usage: %s <pattern> <column-index>\n", os.Args[0])
		os.Exit(1)
	}

	// pattern to search within the CSV line
	pattern := os.Args[1]

	// column index to extract
	colIndex := atoiOrExit(os.Args[2])

	sc := bufio.NewScanner(os.Stdin)

	logger.Println("Program started. Pattern =", pattern, " Column =", colIndex)

	for sc.Scan() {
        line := sc.Text()
        logger.Println("Input JSON tuple:", line)

        // -------- 1. Decode JSON Tuple --------
        var t Tuple
        if err := json.Unmarshal([]byte(line), &t); err != nil {
            logger.Println("JSON unmarshal failed:", err)
            continue
        }

        // -------- 2. Decode Base64 value --------
        decodedValue, err := base64.StdEncoding.DecodeString(string(t.Value))
        if err != nil {
            logger.Println("Base64 decode failed:", err)
            continue
        }

        csvLine := string(decodedValue)
        logger.Println("CSV line:", csvLine)

        // -------- 3. Perform grep on FULL CSV line --------
        if !strings.Contains(csvLine, pattern) {
            continue
        }

        // -------- 4. Parse CSV --------
        r := csv.NewReader(strings.NewReader(csvLine))
        record, err := r.Read()
        if err != nil {
            logger.Println("CSV parse failed:", err)
            continue
        }

        if colIndex < 0 || colIndex >= len(record) {
            logger.Println("Column index out of bounds:", colIndex)
            continue
        }

        colValue := record[colIndex]

        // -------- 5. Build output tuple --------
        out := Tuple{
            ID:    t.ID,
            Key:   colValue,
            Value: t.Value, // keep original Base64 value
        }

        // -------- 6. Emit JSON to stdout --------
        b, err := json.Marshal(out)
        if err != nil {
            logger.Println("Failed to marshal output tuple:", err)
            continue
        }

        fmt.Println(string(b))
        logger.Println("Emitted tuple with key:", colValue)
    }


	logger.Println("Scanner ended, exiting program.")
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
