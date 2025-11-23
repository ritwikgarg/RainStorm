package worker

import (
	"bufio"
	"fmt"
	"io"
	"log"
	"os"
	"os/exec"
	"rainstorm-g33/rainstorm/core"
	generic_utils "rainstorm-g33/utils"
	"strings"
	"sync"
	"time"
)

// TaskRuntime represents one logical task process (stage, index) on this worker.
type TaskRuntime struct {
	req                  core.StartTaskRequest
	cmd                  *exec.Cmd
	mu                   sync.Mutex
	ProcessId            int
	LocalLogFile         *os.File
	input                chan core.Tuple
	closed               chan struct{}
	stopping             bool
	binaryDir            string
	RainstormLocalLogDir string

	//change
	stdinPipe  io.WriteCloser
	stdoutPipe io.ReadCloser

	// onExit is called when the process exits:
	// onExit(taskID, exitErr, wasStopping)
	onExit func(core.TaskID, error, bool)
}

// NewTaskRuntime constructs a TaskRuntime but does not start the process yet.
func NewTaskRuntime(req core.StartTaskRequest, onExit func(core.TaskID, error, bool), binaryDir string, localLogDir string) *TaskRuntime {
	return &TaskRuntime{
		req:                  req,
		input:                make(chan core.Tuple, 1024),
		closed:               make(chan struct{}),
		onExit:               onExit,
		binaryDir:            binaryDir,
		RainstormLocalLogDir: localLogDir,
	}
}

// Start launches the operator binary as a subprocess and starts the tuple loop.
func (tr *TaskRuntime) Start() error {
	tr.mu.Lock()
	defer tr.mu.Unlock()

	if tr.cmd != nil {
		log.Printf(generic_utils.Red+"[task-runtime] task %+v already started\n"+generic_utils.Reset, tr.req.TaskID)
		return fmt.Errorf("task runtime already started")
	}

	// Set the full path to the operator binary
	pathToBinary := fmt.Sprintf("%s/%s", tr.binaryDir, tr.req.Operator)
	log.Printf("[task-runtime] full path to operator binary: %s\n", pathToBinary)

	log.Printf(generic_utils.Green+"[task-runtime] host=%s about to exec operator=%q args=%v\n\n"+generic_utils.Reset,
		hostname(), tr.req.Operator, tr.req.Args)

	// Build the command
	//tr.cmd = exec.Command("/home/echo-wrapper", tr.req.Args...)
	tr.cmd = exec.Command(pathToBinary, tr.req.Args...)

	// FIX #2 — Create pipes
	stdin, err := tr.cmd.StdinPipe()
	if err != nil {
		return fmt.Errorf("failed to open stdin pipe: %w", err)
	}
	stdout, err := tr.cmd.StdoutPipe()
	if err != nil {
		return fmt.Errorf("failed to open stdout pipe: %w", err)
	}
	tr.stdinPipe = stdin
	tr.stdoutPipe = stdout

	// Pass basic metadata via env vars
	env := os.Environ()
	env = append(env,
		fmt.Sprintf("RAINSTORM_STAGE=%d", tr.req.TaskID.Stage),
		fmt.Sprintf("RAINSTORM_TASK_INDEX=%d", tr.req.TaskID.Index),
		fmt.Sprintf("RAINSTORM_LOG_PATH=%s", tr.req.LogPath),
	)
	tr.cmd.Env = env

	// Create a log file for this task's logs with timestamp
	logFilePath := fmt.Sprintf("%s/task_%d_%d_%s.log", tr.RainstormLocalLogDir, tr.req.TaskID.Stage, tr.req.TaskID.Index, time.Now().Format(time.RFC3339Nano))
	logFile, err := os.Create(logFilePath)
	if err != nil {
		return fmt.Errorf("failed to create log file %s: %w", logFilePath, err)
	}
	tr.LocalLogFile = logFile
	log.Printf("[task-runtime] created local log file: %s\n", tr.LocalLogFile.Name())

	if err := tr.cmd.Start(); err != nil {
		return fmt.Errorf("failed to start operator %s: %w", tr.req.Operator, err)
	}

	tr.ProcessId = tr.cmd.Process.Pid
	log.Printf("[task-runtime] operator PID: %d\n", tr.ProcessId)

	// Write header to log file
	_, _ = fmt.Fprintf(tr.LocalLogFile, "Log file created for task: %+v running on PID: %d at: %s\n\n", tr.req.TaskID, tr.ProcessId, time.Now().Format(time.RFC3339))

	// ---- READER GOROUTINE ----
	go tr.stdoutReaderLoop()

	// ---- WRITER GOROUTINE ----
	go tr.stdinWriterLoop()

	// Goroutine to wait for exit
	go func() {
		err := tr.cmd.Wait()

		tr.mu.Lock()
		wasStopping := tr.stopping
		tr.mu.Unlock()

		if err != nil {
			if wasStopping {
				_, _ = fmt.Fprintf(tr.LocalLogFile, "[task-runtime] task: %+v running on PID:%d exited due to leader request at: %d\n", tr.req.TaskID, tr.ProcessId, time.Now().Unix())
				log.Printf(generic_utils.Orange+"[task-runtime] task %+v running on PID:%d exited due to leader request at: %d\n"+generic_utils.Reset, tr.req.TaskID, tr.ProcessId, time.Now().Unix())
			} else {
				_, _ = fmt.Fprintf(tr.LocalLogFile, "[task-runtime] task: %+v running on PID:%d exited with error: %v at: %d\n", tr.req.TaskID, tr.ProcessId, err, time.Now().Unix())
				log.Printf(generic_utils.Red+"[task-runtime] task %+v running on PID:%d exited with error: %v at: %d\n"+generic_utils.Reset, tr.req.TaskID, tr.ProcessId, err, time.Now().Unix())
			}
		} else {
			log.Printf(generic_utils.Orange+"[task-runtime] task %+v exited cleanly\n"+generic_utils.Reset, tr.req.TaskID)
		}

		if tr.onExit != nil {
			tr.onExit(tr.req.TaskID, err, wasStopping)
		}
		close(tr.closed)
	}()

	_, _ = fmt.Fprintf(tr.LocalLogFile, "[task-runtime] started task: %+v with operator=%s running on PID: %d at: %s\n\n", tr.req.TaskID, tr.req.Operator, tr.ProcessId, time.Now().Format(time.RFC3339))
	log.Printf(generic_utils.Green+"[task-runtime] started task %+v with operator=%s\n\n"+generic_utils.Reset, tr.req.TaskID, tr.req.Operator)
	return nil
}

// -------------------------
// READ LOOP (operator stdout)
// -------------------------
func (tr *TaskRuntime) stdoutReaderLoop() {
	reader := bufio.NewScanner(tr.stdoutPipe)

	for reader.Scan() {
		line := reader.Text()
		fmt.Printf("[operator-output] %s\n", line)
		// TODO: send the line to the next stage/operator
	}

	if err := reader.Err(); err != nil {
		log.Printf("stdout read error: %v", err)
	}
}

// -------------------------
// WRITE LOOP (send tuples to operator)
// -------------------------
func (tr *TaskRuntime) stdinWriterLoop() {
	for tuple := range tr.input {
		s := tuple.String() + "\n"
		_, err := tr.stdinPipe.Write([]byte(s))
		if err != nil {
			log.Printf("stdin write failed: %v", err)
			return
		}
	}
}

// Stop requests the task to stop and waits for it.
func (tr *TaskRuntime) Stop() error {
	tr.mu.Lock()
	if tr.cmd == nil {
		tr.mu.Unlock()
		return nil
	}
	tr.stopping = true // marks as stopping to show intentional exit
	cmd := tr.cmd
	stdin := tr.stdinPipe
	input := tr.input
	tr.mu.Unlock()

	// Stop feeding the process
	if stdin != nil {
		_ = stdin.Close()
	}
	if input != nil {
		close(input) // stdinWriterLoop will end
	}

	// Try to kill; ignore "already finished" race.
	if err := cmd.Process.Kill(); err != nil {
		if !isProcessFinishedError(err) {
			log.Printf(generic_utils.Red+
				"[task-runtime] failed to kill task %+v: %v\n"+generic_utils.Reset,
				tr.req.TaskID, err)
			return fmt.Errorf("failed to kill task process: %w", err)
		} else {
			// benign race: process exited before Kill()
			log.Printf("[task-runtime] task %+v already finished before Kill()\n", tr.req.TaskID)
		}
	}
	<-tr.closed

	tr.mu.Lock()
	tr.cmd = nil
	tr.mu.Unlock()
	return nil
}

func (tr *TaskRuntime) Kill() error {
	tr.mu.Lock()
	if tr.cmd == nil {
		tr.mu.Unlock()
		return nil
	}
	tr.stopping = false // marks stopping as false to show ungraceful exit
	cmd := tr.cmd
	stdin := tr.stdinPipe
	input := tr.input
	tr.mu.Unlock()

	// Stop feeding the process
	if stdin != nil {
		_ = stdin.Close()
	}
	if input != nil {
		close(input) // stdinWriterLoop will end
	}
	// Try to kill; ignore "already finished
	if err := cmd.Process.Kill(); err != nil {
		if !isProcessFinishedError(err) {
			log.Printf(generic_utils.Red+
				"[task-runtime] failed to kill task %+v: %v\n"+generic_utils.Reset,
				tr.req.TaskID, err)
			return fmt.Errorf("failed to kill task process: %w", err)
		} else {
			// benign race: process exited before Kill()
			log.Printf("[task-runtime] task %+v already finished before Kill()\n", tr.req.TaskID)
		}
	}

	<-tr.closed

	tr.mu.Lock()
	tr.cmd = nil
	tr.mu.Unlock()
	return nil
}

// Deliver injects a tuple into this task's input channel.
func (tr *TaskRuntime) Deliver(t core.Tuple) error {
	select {
	case tr.input <- t:
		return nil
	default:
		// You may choose to block here for backpressure instead of dropping.
		return fmt.Errorf("input channel full for task %+v", tr.req.TaskID)
	}
}

// helper to detect "process already finished"
func isProcessFinishedError(err error) bool {
	if err == nil {
		return false
	}
	s := err.Error()
	return strings.Contains(s, "process already finished") ||
		strings.Contains(s, "no such process")
}

func hostname() string {
	h, err := os.Hostname()
	if err != nil {
		return "unknown-host"
	}
	return h
}
