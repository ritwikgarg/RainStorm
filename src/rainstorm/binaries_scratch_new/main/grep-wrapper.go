//package main
//
//import (
//	"io"
//	"os"
//	"os/exec"
//)
//
//func main() {
//	//grepPath := "/usr/bin/grep" // Git Bash grep
//	//grepPath := "C:\Program Files\\Git\\usr\\bin\\grep.exe" // Git Bash grep
//	grepPath := `C:\Program Files\Git\usr\bin\grep.exe`
//
//	args := os.Args[1:]
//	cmd := exec.Command(grepPath, args...)
//
//	cmd.Stdin = os.Stdin
//	cmd.Stdout = os.Stdout
//	cmd.Stderr = os.Stderr
//
//	if err := cmd.Run(); err != nil {
//		io.WriteString(os.Stderr, err.Error())
//		os.Exit(1)
//	}
//}

package main

import (
	"fmt"
	"os"
	"os/exec"
)

func main() {
	//grepPath := "/bin/grep" // Git Bash grep
	grepPath := "/usr/bin/grep" // Git Bash grep
	//grepPath := `C:\Program Files\Git\usr\bin\grep.exe`

	args := os.Args[1:]
	cmd := exec.Command(grepPath, args...)

	// Pass stdin normally
	cmd.Stdin = os.Stdin

	// Capture both stdout + stderr
	output, err := cmd.CombinedOutput()

	// Convert []byte → string
	result := string(output)

	fmt.Println("Captured output:")
	fmt.Println(result)

	if err != nil {
		fmt.Println("Error:", err)
	}
}
