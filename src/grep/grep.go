package grep

type Request struct {
	Command string // e.g. grep -i "warn"
}

type Response struct {
	Output string // stdout of grep
	Error  string // error message if grep fails
	Count  int    // number of matching lines
}
