package grep

type Request struct {
	Command string // e.g. "grep main server.go"
}

type Response struct {
	Output string // stdout or stderr of grep
	Error  string // error message if grep fails
}
