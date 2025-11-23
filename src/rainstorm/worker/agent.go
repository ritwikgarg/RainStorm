package worker

import (
	"fmt"
	"log"
	"os"
	"rainstorm-g33/config"
	"rainstorm-g33/rainstorm/cmd/client"
	"rainstorm-g33/rainstorm/cmd/server"
	"rainstorm-g33/rainstorm/core"
	generic_utils "rainstorm-g33/utils"
	"sync"
	"sync/atomic"
)

// Agent owns all local task runtimes on this worker VM.
// It knows how to start/stop tasks and reports failures to the leader
type Agent struct {
	mu             sync.Mutex
	tasks          map[core.TaskID]*TaskRuntime
	taskMap        map[int]map[int]core.WorkerInfo // current task map
	taskMapVersion atomic.Int64                    // current task map version
	leaderAddr     string                          // domain name for leader HTTP server
	self           core.WorkerInfo                 // this worker's identity (NodeID, Addr)
	httpClient     *client.HTTPClient
	Handlers       server.Handlers
	Config         config.Config
}

// NewAgent constructs an Agent with a leader address and self WorkerInfo.
func NewAgent(leaderAddr string, self core.WorkerInfo, httpClient *client.HTTPClient, config config.Config) *Agent {
	a := &Agent{
		tasks:          make(map[core.TaskID]*TaskRuntime),
		taskMap:        make(map[int]map[int]core.WorkerInfo),
		taskMapVersion: atomic.Int64{}, // initializes to 0
		leaderAddr:     leaderAddr,
		self:           self,
		httpClient:     httpClient,
		Config:         config,
	}

	a.Handlers = server.Handlers{
		OnStart:         a.StartTask,
		OnStop:          a.StopTask,
		OnKill:          a.KillTask,
		OnTaskMapUpdate: a.HandleTaskMapUpdate,
	}

	// Check if RainstormLocalLogDir exists, create if not
	if _, err := os.Stat(config.RainstormLocalLogDir); os.IsNotExist(err) {
		err := os.MkdirAll(config.RainstormLocalLogDir, os.ModePerm)
		if err != nil {
			log.Fatalf(generic_utils.Red+"[worker-agent] failed to create RainstormLocalLogDir %s: %v\n"+generic_utils.Reset, config.RainstormLocalLogDir, err)
		}
	}

	return a
}

// StartTask creates (or restarts) a TaskRuntime and starts it.
func (a *Agent) StartTask(req core.StartTaskRequest) (core.WorkerInfo, error) {
	a.mu.Lock()
	defer a.mu.Unlock()

	if tr, ok := a.tasks[req.TaskID]; ok {
		log.Printf(generic_utils.Blue+"[worker-agent] task already exists, restarting: %+v\n\n"+generic_utils.Reset, req.TaskID)
		_ = tr.Stop()
	}

	// Pass a callback so TaskRuntime can notify us on exit.
	tr := NewTaskRuntime(req, a.handleTaskExit, a.Config.RainstormBinaryDir, a.Config.RainstormLocalLogDir)
	if err := tr.Start(); err != nil {
		log.Printf(generic_utils.Red+"[worker-agent] failed to start task runtime: %v\n"+generic_utils.Reset, err)
		return core.WorkerInfo{}, fmt.Errorf("failed to start task runtime: %w", err)
	}

	a.tasks[req.TaskID] = tr

	// Log success
	log.Printf(generic_utils.Blue+"[worker-agent] started task %+v on worker %v\n\n"+generic_utils.Reset, req.TaskID, a.self.NodeID)
	response := core.WorkerInfo{
		NodeID:           a.self.NodeID,
		ProcessID:        tr.ProcessId,
		LocalLogFileName: tr.LocalLogFile.Name(),
	}
	return response, nil
}

// StopTask stops a TaskRuntime and removes it from the map.
func (a *Agent) StopTask(t core.StopTaskRequest) (core.WorkerInfo, error) {
	a.mu.Lock()
	tr, ok := a.tasks[t.TaskID]
	a.mu.Unlock()

	if !ok {
		log.Printf(generic_utils.Red+"[worker-agent] StopTask: no such task %+v\n"+generic_utils.Reset, t)
		return core.WorkerInfo{}, nil
	}

	if err := tr.Stop(); err != nil {
		log.Printf(generic_utils.Red+"[worker-agent] failed to stop task runtime: %v\n"+generic_utils.Reset, err)
		return core.WorkerInfo{}, fmt.Errorf("failed to stop task runtime: %w", err)
	}

	response := core.WorkerInfo{
		NodeID:           a.self.NodeID,
		ProcessID:        tr.ProcessId,
		LocalLogFileName: tr.LocalLogFile.Name(),
	}
	// Do NOT delete here; handleTaskExit will clean up.
	log.Printf(generic_utils.Blue+"[worker-agent] StopTask: requested stop for %+v on worker %v\n\n"+generic_utils.Reset, t.TaskID, a.self.NodeID)
	return response, nil
}

func (a *Agent) KillTask(t core.KillTaskRequest) (core.WorkerInfo, error) {
	a.mu.Lock()
	tr, ok := a.tasks[t.TaskID]
	a.mu.Unlock()

	if !ok {
		log.Printf(generic_utils.Red+"[worker-agent] KillTask: no such task %+v\n"+generic_utils.Reset, t)
		return core.WorkerInfo{}, nil
	}

	if err := tr.Kill(); err != nil {
		log.Printf(generic_utils.Red+"[worker-agent] failed to kill task runtime: %v\n"+generic_utils.Reset, err)
		return core.WorkerInfo{}, fmt.Errorf("failed to kill task runtime: %w", err)
	}

	response := core.WorkerInfo{
		NodeID:           a.self.NodeID,
		ProcessID:        tr.ProcessId,
		LocalLogFileName: tr.LocalLogFile.Name(),
	}
	// Do NOT delete here; handleTaskExit will clean up.
	log.Printf(generic_utils.Blue+"[worker-agent] KillTask: requested kill for %+v on worker %v\n\n"+generic_utils.Reset, t.TaskID, a.self.NodeID)
	return response, nil
}

// HandleTaskMapUpdate processes a new task map from the leader.
func (a *Agent) HandleTaskMapUpdate(payload core.TaskMapPayload) error {
	a.mu.Lock()
	defer a.mu.Unlock()

	// Check if the version is newer
	if payload.TaskMapVersion > a.taskMapVersion.Load() {
		a.taskMapVersion.Store(int64(payload.TaskMapVersion))
		a.taskMap = payload.TaskMap
		log.Printf(generic_utils.Green+"[worker-agent] updated task map to version %d: \n"+generic_utils.Reset, payload.TaskMapVersion)
		for stage, tasks := range payload.TaskMap {
			log.Printf("[worker-agent] stage %d:\n", stage)
			for taskID, workerInfo := range tasks {
				log.Printf("  Task: %d, Worker: %s\n", taskID, generic_utils.ResolveDNSFromIP(workerInfo.NodeID.NodeIDToString()))
			}
		}
	} else {
		log.Printf(generic_utils.Yellow+"[worker-agent] received stale task map version %d (current %d), ignoring\n"+generic_utils.Reset, payload.TaskMapVersion, a.taskMapVersion.Load())
	}
	return nil
}

// handleTaskExit is called by TaskRuntime when the underlying process exits.
// If exitErr is non-nil and the exit was not intentional, we notify the leader.
func (a *Agent) handleTaskExit(taskID core.TaskID, exitErr error, wasStopping bool) {
	a.mu.Lock()
	delete(a.tasks, taskID)
	a.mu.Unlock()

	if wasStopping {
		// This was a deliberate Stop(); don't treat as failure.
		log.Printf(generic_utils.Orange+"[worker-agent] task %+v exited due to leader request\n"+generic_utils.Reset, taskID)
		return
	}

	if exitErr == nil {
		log.Printf(generic_utils.Orange+"[worker-agent] task %+v exited cleanly\n"+generic_utils.Reset, taskID)
		return
	}

	log.Printf(generic_utils.Red+"[worker-agent] task %+v exited with error: %v, notifying leader\n"+generic_utils.Reset, taskID, exitErr)
	go a.httpClient.NotifyLeaderTaskFailed(taskID, a.self, exitErr)
}
