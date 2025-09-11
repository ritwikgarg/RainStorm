package main

import (
	"bufio"
	"time"

	//"dlq-g33/grep" // import shared package
	"fmt"
	"net"
	"net/rpc"
	"os"
	"os/exec"
	"strconv"
	"strings"
)

type Request struct {
	Command string // e.g. "grep main server.go"
}

type Response struct {
	Output string // stdout of grep
	Error  string // error message if grep fails
	Count  int    // number of matching lines
}

// -------- RPC SERVER --------
type GrepService struct{}

func (s *GrepService) Run(req *Request, res *Response) error {
	// Get local machine index
	machineIndex := getMachineIndex()

	// Compute log file name for this machine
	logFileName := fmt.Sprintf("../logs/machine.%d.log", machineIndex)

	// Build full command: append log file at the end
	fullCmd := fmt.Sprintf("%s %s", req.Command, logFileName)

	// Use shell to run the command so all flags, quotes, etc. work
	cmd := exec.Command("sh", "-c", fullCmd)
	output, err := cmd.CombinedOutput()

	// Handle exit codes
	if exitErr, ok := err.(*exec.ExitError); ok {
		code := exitErr.ExitCode()
		if code == 1 {
			// No matches
			res.Output = ""
			res.Error = "no matches found"
			return nil
		} else if code == 2 {
			// Invalid grep command
			res.Output = ""
			res.Error = "grep command failed: invalid syntax or usage"
			return nil
		}
	}

	if err != nil {
		res.Error = err.Error()
		return nil
	}

	// ------- Process grep output --------

	// Add [machine.X.log] before every line
	outputStr := string(output)
	lines := strings.Split(outputStr, "\n") // do NOT TrimSpace

	// If the last line is empty (common when grep ends with a newline), remove it
	if len(lines) > 0 && lines[len(lines)-1] == "" {
		lines = lines[:len(lines)-1]
	}

	// Prepend metadata to every line
	count := 0
	for i, line := range lines {
		lines[i] = fmt.Sprintf("[machine.%d.log] %s", machineIndex, line)
		count++
	}

	// Join all lines into a single string
	res.Output = strings.Join(lines, "\n")

	// Append the count of matching lines
	res.Count = count
	return nil
}

func getMachineIndex() int {
	hostname, _ := os.Hostname()

	// hostname looks like "fa25-cs425-3301.cs.illinois.edu"
	parts := strings.Split(hostname, ".")
	short := parts[0] // "fa25-cs425-3301"

	// last 2 characters
	index := short[len(short)-2:]
	fmt.Println("Index:", index) // "01"

	indexInt, _ := strconv.Atoi(index)
	fmt.Println("Index as int:", indexInt)
	return indexInt // "01" -> 1
}

// ---------------- START SERVER ----------------
func startServer(port int) {
	_ = rpc.Register(new(GrepService))

	// This server runs on the localhost, hence we only pass ":port"
	address := fmt.Sprintf(":%d", port)
	ln, err := net.Listen("tcp", address)
	if err != nil {
		fmt.Println("Server listen error:", err)
		return
	}
	fmt.Println("Server listening on", address)

	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				fmt.Println("Accept error:", err)
				continue
			}
			go rpc.ServeConn(conn)
		}
	}()
}

// -------- CLIENT --------
func sendRequest(peer string, cmd string) (string, int) {
	client, err := rpc.Dial("tcp", peer)
	if err != nil {
		// Return error as log output but count = 0
		return fmt.Sprintf("[%s] connection failed: %v", peer, err), 0
	}
	defer client.Close()

	req := Request{Command: cmd}
	var res Response
	callErr := client.Call("GrepService.Run", &req, &res)
	if callErr != nil {
		return fmt.Sprintf("[%s] call error: %v", peer, callErr), 0
	}

	if res.Error != "" {
		return fmt.Sprintf("[%s] error: %s", peer, res.Error), 0
	}

	if res.Output != "" { // grep found matches
		// Count matches by counting newlines (last line may be empty)
		lines := strings.Split(strings.TrimSuffix(res.Output, "\n"), "\n")
		return res.Output, len(lines)
	}

	// No matches
	return "", 0
}

// // -------- CLIENT --------
// func sendRequest(peer string, cmd string, results chan<- string) {
// 	client, err := rpc.Dial("tcp", peer)
// 	if err != nil {
// 		results <- fmt.Sprintf("[%s] connection failed: %v", peer, err)
// 		return
// 	}
// 	defer client.Close()

// 	req := Request{Command: cmd}
// 	var res Response
// 	callErr := client.Call("GrepService.Run", &req, &res)
// 	if callErr != nil {
// 		results <- fmt.Sprintf("[%s] call error: %v", peer, callErr)
// 		return
// 	}

// 	if res.Error != "" {
// 		results <- fmt.Sprintf("[%s] error: %s", peer, res.Error)
// 	} else if res.Output != "" { // only if grep returned matches
// 		// output := fmt.Sprintf("[%s] %s", peer, res.Output)
// 		// results <- output
// 		/* results <- res.Output --> use this in actual code */

// 		lines := strings.Split(res.Output, "\n")
// 		for i, line := range lines {
// 			lines[i] = fmt.Sprintf("[%s] %s", peer, line)
// 		}

// 		results <- strings.Join(lines, "\n") // send ONE message per peer
// 	} else {
// 		results <- "" // no output to send back
// 	}
// }

// func writeOutputToNewFile(output string) error {
// 	// Get hostname
// 	hostname, err := os.Hostname()
// 	if err != nil {
// 		hostname = "unknown"
// 	}

// 	// Sanitize hostname for filename
// 	hostname = strings.ReplaceAll(hostname, ".", "_")

// 	// Timestamp for filename
// 	timestamp := time.Now().Format("20060102_150405") // YYYYMMDD_HHMMSS

// 	// Ensure output directory exists
// 	outputDir := "../output"
// 	if err := os.MkdirAll(outputDir, 0755); err != nil {
// 		return fmt.Errorf("failed to create output directory: %w", err)
// 	}

// 	// Build filename
// 	filename := fmt.Sprintf("%s/grep_%s_%s.log", outputDir, hostname, timestamp)

// 	// Create and write to file
// 	file, err := os.Create(filename)
// 	if err != nil {
// 		return err
// 	}
// 	defer file.Close()

// 	_, err = file.WriteString(output)
// 	return err
// }

func writeOutputToNewFile(output, peerName, timestamp string) error {
	// Sanitize peer name for filename
	safePeerName := strings.ReplaceAll(peerName, ":", "_")
	safePeerName = strings.ReplaceAll(safePeerName, ".", "_")

	// Ensure output directory for this run exists
	outputDir := fmt.Sprintf("../output/%s", timestamp)
	if err := os.MkdirAll(outputDir, 0755); err != nil {
		return fmt.Errorf("failed to create output directory: %w", err)
	}

	// Build filename
	filename := fmt.Sprintf("%s/%s.log", outputDir, safePeerName)

	// Create and write to file
	file, err := os.Create(filename)
	if err != nil {
		return err
	}
	defer file.Close()

	_, err = file.WriteString(output)
	return err
}

// // -------- MAIN --------
// func main() {
// 	// Specify the port for the RPC server
// 	port := 9000

// 	// Start the RPC server in a separate goroutine that serves grep requests to other peer machines
// 	startServer(port)

// 	totalMachines := 10
// 	localIndex := getMachineIndex()

// 	// Build peers array dynamically
// 	peers := []string{}
// 	for i := 1; i <= totalMachines; i++ {
// 		peers = append(peers, fmt.Sprintf("fa25-cs425-33%02d.cs.illinois.edu:%d", i, port))
// 	}

// 	fmt.Printf("Machine %d listening on port %d, peers: %v\n", localIndex, port, peers)

// 	// ---------------- REPL loop ----------------
// 	reader := bufio.NewScanner(os.Stdin)
// 	for {
// 		fmt.Print(">> ")
// 		if !reader.Scan() {
// 			break
// 		}
// 		cmd := reader.Text()
// 		if strings.TrimSpace(cmd) == "" {
// 			continue
// 		}

// 		// Send command to peers
// 		results := make(chan string, len(peers))
// 		for _, peer := range peers {
// 			// Send grep request to all peers (including itself)
// 			go sendRequest(peer, cmd, results)
// 		}

// 		//Write all peer outputs to a timestamped log file
// 		runTimestamp := time.Now().Format("20060102_150405")

// 		// Collect responses
// 		for i := 0; i < len(peers); i++ {
// 			r := <-results
// 			peer := peers[i] // corresponding peer name
// 			if r != "" {
// 				fmt.Printf("[%s]\n%s\n", peer, r) // print peer name + result
// 				if err := writeOutputToNewFile(r, peer, runTimestamp); err != nil {
// 					fmt.Println("Failed to write log:", err)
// 				}
// 			}
// 		}

// 	}
// }

// -------- MAIN --------
func main() {
	// Specify the port for the RPC server
	port := 9000

	// Start the RPC server in a separate goroutine that serves grep requests to other peer machines
	startServer(port)

	totalMachines := 10
	localIndex := getMachineIndex()

	// Build peers array dynamically
	peers := []string{}
	for i := 1; i <= totalMachines; i++ {
		peers = append(peers, fmt.Sprintf("fa25-cs425-33%02d.cs.illinois.edu:%d", i, port))
	}

	fmt.Printf("Machine %d listening on port %d, peers: %v\n", localIndex, port, peers)

	// ---------------- REPL loop ----------------
	reader := bufio.NewScanner(os.Stdin)
	for {
		fmt.Print(">> ")
		if !reader.Scan() {
			break
		}
		cmd := reader.Text()
		if strings.TrimSpace(cmd) == "" {
			continue
		}

		// Send command to peers
		type result struct {
			peer   string
			output string
			count  int
		}
		results := make(chan result, len(peers))

		for _, peer := range peers {
			go func(peer string) {
				// sendRequest should now return (output string, count int)
				out, count := sendRequest(peer, cmd)
				results <- result{peer: peer, output: out, count: count}
			}(peer)
		}

		// Create timestamped folder for this command
		runTimestamp := time.Now().Format("20060102_150405")

		// Collect responses
		totalCount := 0
		for i := 0; i < len(peers); i++ {
			res := <-results
			if res.count > 0 {
				// Print only the count to terminal
				fmt.Printf("[%s] Matches: %d\n", res.peer, res.count)

				// Write detailed output to file
				if err := writeOutputToNewFile(res.output, res.peer, runTimestamp); err != nil {
					fmt.Println("Failed to write log:", err)
				}

				totalCount += res.count
			}
		}

		fmt.Printf("TOTAL MATCHES ACROSS ALL PEERS: %d\n", totalCount)
	}
}
