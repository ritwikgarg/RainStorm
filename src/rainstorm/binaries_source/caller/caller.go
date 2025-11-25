package caller

import (
	"bytes"
	"fmt"
	"os/exec"
)

func main() {
	// path to your wrapper binary
	wrapper := `./grep-wrapper`

	// args to wrapper (these become args to grep)
	args := []string{"hello"}

	cmd := exec.Command(wrapper, args...)

	// input text for grep
	input := "hello world\nfoo bar\nhello sagar\n"

	// send input to wrapper's stdin
	cmd.Stdin = bytes.NewBufferString(input)

	// capture output
	output, err := cmd.CombinedOutput()

	if err != nil {
		fmt.Println("Error:", err)
	}

	result := string(output)

	fmt.Println("Output from wrapper:\n", result)
}
