package main

import (
	"bufio"
	"dlq-g33/grep" // import your shared package
	"fmt"
	"net"
	"net/rpc"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"time"
)

// -------- RPC SERVER --------
type GrepService struct{}

func (s *GrepService) Run(req *grep.Request, res *grep.Response) error {
	// Get local machine index
	machineIndex := getMachineIndex()

	// Compute log file name for this machine
	logFileName := fmt.Sprintf("../logs/machine.%d.log", machineIndex)

	// Parse the command
	parts := strings.Fields(req.Command)
	if len(parts) == 0 || parts[0] != "grep" {
		res.Error = "only grep commands allowed"
		return nil
	}

	// Always append the correct log file for THIS machine
	// Example: client sends "grep ERROR"
	// Server executes: grep ERROR machine.X.log
	parts = append(parts, logFileName)

	cmd := exec.Command(parts[0], parts[1:]...)
	output, err := cmd.CombinedOutput()

	// If exit status is 1, grep found no matches → send nothing
	if exitErr, ok := err.(*exec.ExitError); ok {
		if exitErr.ExitCode() == 1 {
			res.Output = "" // nothing to send back
			res.Error = ""  // no error
			return nil
		}
	}

	if err != nil {
		res.Error = err.Error()
		return nil
	}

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
	res.Output = fmt.Sprintf("%s\n[machine.%d.log] [COUNT] %d", res.Output, machineIndex, count)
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
func sendRequest(peer string, cmd string, results chan<- string) {
	client, err := rpc.Dial("tcp", peer)
	if err != nil {
		results <- fmt.Sprintf("[%s] connection failed: %v", peer, err)
		return
	}
	defer client.Close()

	req := grep.Request{Command: cmd}
	var res grep.Response
	callErr := client.Call("GrepService.Run", &req, &res)
	if callErr != nil {
		results <- fmt.Sprintf("[%s] call error: %v", peer, callErr)
		return
	}

	if res.Error != "" {
		results <- fmt.Sprintf("[%s] error: %s", peer, res.Error)
	} else if res.Output != "" { // only if grep returned matches
		// output := fmt.Sprintf("[%s] %s", peer, res.Output)
		// results <- output
		/* results <- res.Output --> use this in actual code */

		lines := strings.Split(res.Output, "\n")
		for i, line := range lines {
			lines[i] = fmt.Sprintf("[%s] %s", peer, line)
		}

		results <- strings.Join(lines, "\n") // send ONE message per peer
	} else {
		results <- "" // no output to send back
	}
}

func writeOutputToNewFile(output string) error {
	// Get hostname
	hostname, err := os.Hostname()
	if err != nil {
		hostname = "unknown"
	}

	// Sanitize hostname for filename
	hostname = strings.ReplaceAll(hostname, ".", "_")

	// Timestamp for filename
	timestamp := time.Now().Format("20060102_150405") // YYYYMMDD_HHMMSS

	// Ensure output directory exists
	outputDir := "../output"
	if err := os.MkdirAll(outputDir, 0755); err != nil {
		return fmt.Errorf("failed to create output directory: %w", err)
	}

	// Build filename
	filename := fmt.Sprintf("%s/grep_%s_%s.log", outputDir, hostname, timestamp)

	// Create and write to file
	file, err := os.Create(filename)
	if err != nil {
		return err
	}
	defer file.Close()

	_, err = file.WriteString(output)
	return err
}

// -------- MAIN --------
func main() {
	// Start server on this machine
	port := 9000
	startServer(port)

	totalMachines := 10 // change this easily to 3, 5, 10, etc.
	localIndex := getMachineIndex()

	// Build peers slice dynamically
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
		results := make(chan string, len(peers))
		for _, peer := range peers {
			go sendRequest(peer, cmd, results)
		}

		// Collect responses
		var allOutput strings.Builder
		for i := 0; i < len(peers); i++ {
			r := <-results
			if r != "" {
				allOutput.WriteString(r + "\n")
				fmt.Println(r) // print to console as well
			}
		}

		// Write all peer outputs to a timestamped log file
		if allOutput.Len() > 0 {
			if err := writeOutputToNewFile(allOutput.String()); err != nil {
				fmt.Println("Failed to write log:", err)
			}
		}
	}
}
