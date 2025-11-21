package worker

import (
	"fmt"
	"os"
	"os/exec"
	"rainstorm-g33/rainstorm/core"
	"sync"
)

// TaskRuntime represents one logical task process (stage, index) on this worker.
type TaskRuntime struct {
	req       core.StartTaskRequest
	cmd       *exec.Cmd
	mu        sync.Mutex
	input     chan core.Tuple
	closed    chan struct{}
	stopping  bool
	binaryDir string

	// onExit is called when the process exits:
	// onExit(taskID, exitErr, wasStopping)
	onExit func(core.TaskID, error, bool)
}

// NewTaskRuntime constructs a TaskRuntime but does not start the process yet.
func NewTaskRuntime(req core.StartTaskRequest, onExit func(core.TaskID, error, bool), binaryDir string) *TaskRuntime {
	return &TaskRuntime{
		req:       req,
		input:     make(chan core.Tuple, 1024),
		closed:    make(chan struct{}),
		onExit:    onExit,
		binaryDir: binaryDir,
	}
}

// Start launches the operator binary as a subprocess and starts the tuple loop.
func (tr *TaskRuntime) Start() error {
	tr.mu.Lock()
	defer tr.mu.Unlock()

	if tr.cmd != nil {
		return fmt.Errorf("task runtime already started")
	}

	// Set the full path to the operator binary
	pathToBinary := fmt.Sprintf("%s/%s", tr.binaryDir, tr.req.Operator)

	// Build the command
	tr.cmd = exec.Command(pathToBinary, tr.req.Args...)

	// Pass basic metadata via env vars
	env := os.Environ()
	env = append(env,
		fmt.Sprintf("RAINSTORM_STAGE=%d", tr.req.TaskID.Stage),
		fmt.Sprintf("RAINSTORM_TASK_INDEX=%d", tr.req.TaskID.Index),
		fmt.Sprintf("RAINSTORM_LOG_PATH=%s", tr.req.LogPath),
	)
	tr.cmd.Env = env

	// Inherit stdout/stderr
	tr.cmd.Stdout = os.Stdout
	tr.cmd.Stderr = os.Stderr

	if err := tr.cmd.Start(); err != nil {
		return fmt.Errorf("failed to start operator %s: %w", tr.req.Operator, err)
	}

	// Goroutine to wait for exit
	go func() {
		err := tr.cmd.Wait()

		tr.mu.Lock()
		wasStopping := tr.stopping
		tr.mu.Unlock()

		if err != nil {
			fmt.Printf("[task-runtime] task %+v exited with error: %v\n", tr.req.TaskID, err)
		} else {
			fmt.Printf("[task-runtime] task %+v exited cleanly\n", tr.req.TaskID)
		}

		if tr.onExit != nil {
			tr.onExit(tr.req.TaskID, err, wasStopping)
		}
		close(tr.closed)
	}()

	fmt.Printf("[task-runtime] started task %+v with operator=%s\n", tr.req.TaskID, tr.req.Operator)
	return nil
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
	tr.mu.Unlock()

	// TODO: make sure the task dies only affter it has written all outputs on HyDFS
	// You could implement a more graceful shutdown; for now just kill it.
	if err := cmd.Process.Kill(); err != nil {
		return fmt.Errorf("failed to kill task process: %w", err)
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
