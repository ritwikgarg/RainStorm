package worker

import (
	"fmt"
	"log"
	"os"
	"rainstorm-g33/config"
	"rainstorm-g33/rainstorm/cmd/client"
	"rainstorm-g33/rainstorm/cmd/server"
	"rainstorm-g33/rainstorm/core"
	routing_utils "rainstorm-g33/rainstorm/utils"
	generic_utils "rainstorm-g33/utils"
	"sync"
	"sync/atomic"
	"time"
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
		OnReceiveTuple:  a.ProcessIncomingTuple,
		OnTupleAck:      a.HandleTupleAck,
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

	// TODO: Fetch any previous log file from HyDFS for exactly-once processing before starting

	// Pass a callback so TaskRuntime can notify us on exit and taskOutput
	tr := NewTaskRuntime(req, a.handleTaskExit, a.handleTaskOutput, a.Config.RainstormBinaryDir, a.Config.RainstormLocalLogDir)

	if err := tr.Start(); err != nil {
		log.Printf(generic_utils.Red+"[worker-agent] failed to start task runtime: %v\n"+generic_utils.Reset, err)
		return core.WorkerInfo{}, fmt.Errorf("failed to start task runtime: %w", err)
	}

	// Create a log file for this task's logs with timestamp
	logFilePath := fmt.Sprintf("%s/task_%d_%d_%s.log", tr.RainstormLocalLogDir, tr.req.TaskID.Stage, tr.req.TaskID.TaskIndex, time.Now().Format(time.RFC3339Nano))
	logFile, err := os.Create(logFilePath)
	if err != nil {
		return core.WorkerInfo{}, fmt.Errorf("failed to create log file %s: %w", logFilePath, err)
	}
	tr.LocalLogFile = logFile
	log.Printf("[task-runtime] created local log file: %s\n", tr.LocalLogFile.Name())

	// Write header to log file
	_, _ = fmt.Fprintf(tr.LocalLogFile, "Log file created for task: %+v running on PID: %d at: %s\n\n", tr.req.TaskID, tr.ProcessId, time.Now().Format(time.RFC3339))
	_, _ = fmt.Fprintf(tr.LocalLogFile, "[task-runtime] started task: %+v with operator=%s running on PID: %d at: %s\n\n", tr.req.TaskID, tr.req.Operator, tr.ProcessId, time.Now().Format(time.RFC3339))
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
	tr := a.tasks[taskID]
	delete(a.tasks, taskID)
	a.mu.Unlock()

	if wasStopping {
		_, _ = fmt.Fprintf(tr.LocalLogFile, "[task-runtime] task: %+v running on PID:%d exited due to leader request at: %d\n", tr.req.TaskID, tr.ProcessId, time.Now().Unix())
		// This was a deliberate Stop(); don't treat as failure.
		log.Printf(generic_utils.Orange+"[worker-agent] task %+v exited due to leader request\n"+generic_utils.Reset, taskID)
		return
	}

	if exitErr == nil {
		log.Printf(generic_utils.Orange+"[worker-agent] task %+v exited cleanly\n"+generic_utils.Reset, taskID)
		return
	}

	_, _ = fmt.Fprintf(tr.LocalLogFile, "[task-runtime] task: %+v running on PID:%d exited with error: %v at: %d\n", tr.req.TaskID, tr.ProcessId, exitErr, time.Now().Unix())
	log.Printf(generic_utils.Red+"[worker-agent] task %+v exited with error: %v, notifying leader\n"+generic_utils.Reset, taskID, exitErr)
	go a.httpClient.NotifyLeaderTaskFailed(taskID, a.self, exitErr)
}

// ---------------------- Tuple Processing -------------------------------

func (a *Agent) ProcessIncomingTuple(req core.DeliverTupleRequest) error {
	a.mu.Lock()
	tr, ok := a.tasks[req.TaskID]
	version := a.taskMapVersion.Load()
	a.mu.Unlock()

	if !ok {
		log.Printf(generic_utils.Red+
			"[worker-agent] no such task %+v to deliver tuple %+v\n"+
			generic_utils.Reset, req.TaskID, req.Tuple.ID)
		return fmt.Errorf("no such task %+v", req.TaskID)
	}

	if req.TaskMapVersion < version {
		log.Printf(generic_utils.Red+
			"[worker-agent] received tuple for task %+v with stale task map version %d (current %d)\n"+
			generic_utils.Reset, req.TaskID, req.TaskMapVersion, version)
		return fmt.Errorf("stale task map version received in tuple. received: %d , current: %d",
			req.TaskMapVersion, version)
	}
	// TODO: duplicate detection for exactly-once

	if err := tr.Deliver(req.Tuple); err != nil {
		log.Printf(generic_utils.Red+
			"[worker-agent] failed to enqueue tuple %+v for task %+v: %v\n"+
			generic_utils.Reset, req.Tuple.ID, req.TaskID, err)
		return err
	}

	log.Printf(generic_utils.Cyan+
		"[worker-agent] enqueued tuple: %+v received from :%+v sent for task: %+v\n"+
		generic_utils.Reset, req.Tuple, req.Tuple.ID, req.TaskID)
	return nil
}

// handleTaskOutput is invoked when a local task finishes processing a tuple
// and emits a downstream tuple.
func (a *Agent) handleTaskOutput(from core.TaskID, t core.Tuple, localLogFile *os.File, taskRuntimeStage int, taskRuntimeIndex int, sequenceNumber int64) {
	nextStage := from.Stage + 1
	var lastStage bool

	if nextStage == len(a.taskMap) {
		log.Printf("[agent] task: %+v emitted tuple %+v but this is the last stage %d\n", from, t.ID, from.Stage)
		lastStage = true
	} else if nextStage > len(a.taskMap) {
		log.Printf("[agent] task: %+v emitted tuple %+v but next stage %d exceeds total stages %d\n", from, t.ID, nextStage, len(a.taskMap))
		return
	}

	if !lastStage {
		log.Printf("[agent] task: %+v emitted tuple %+v to next stage %d\n", from, t.ID, nextStage)
	}

	a.mu.Lock()
	taskMapCopy := a.taskMap // stage -> (taskIdx -> WorkerInfo)
	version := a.taskMapVersion.Load()
	self := a.self
	a.mu.Unlock()

	// Pick destination for the output tuple
	taskID := core.TaskID{}
	var destWorker core.WorkerInfo
	var ok bool
	if !lastStage {
		taskID, destWorker, ok = routing_utils.PickDestination(taskMapCopy, nextStage, t.Key)
		if !ok {
			log.Printf("[agent] no destination for tuple key %q in stage %d", t.Key, nextStage)
			return
		}
	}

	if !lastStage {
		// Log the output tuple to local log
		_, _ = fmt.Fprintf(localLogFile, "[task-runtime] task: %+v emitted tuple: %+v to stage: %d, task: %d at: %d\n", from, t, taskID.Stage, taskID.TaskIndex, time.Now().Unix())
	} else {
		_, _ = fmt.Fprintf(localLogFile, "[task-runtime] task: %+v emitted tuple: %+v at last stage at: %d\n", from, t, time.Now().Unix())
	}

	// Update the tuple's ID to mark current stage and task as the producer
	updatedProducerInTupleID := core.TupleID{ // (self)
		Stage:     taskRuntimeStage,
		TaskIndex: taskRuntimeIndex,
		Seq:       uint64(sequenceNumber),
	}

	newTuple := core.Tuple{
		ID:    updatedProducerInTupleID,
		Key:   t.Key,
		Value: t.Value,
	}

	// TODO: 1) Add updated output tuple on HyDFS (IN/OUT logs for exactly-once)

	// 2) Send tuple to next stage (if not last stage)
	if !lastStage {
		if destWorker.NodeID == self.NodeID {
			log.Printf("[agent] task: %+v is delivering tuple %+v locally to %v\n", from, t.ID, taskID)
			// local delivery
			req := core.DeliverTupleRequest{
				TaskID:         taskID,
				Tuple:          newTuple,
				TaskMapVersion: version,
			}
			if err := a.ProcessIncomingTuple(req); err != nil {
				log.Printf("[agent] failed to deliver tuple locally to %v: %v", taskID, err)
			}
		} else {
			log.Printf("[agent] task: %+v is delivering tuple %+v remotely to %v at Addr:%v\n", from, t.ID, taskID, generic_utils.ResolveDNSFromIP(destWorker.NodeID.NodeIDToString()))
			// remote delivery via HTTP
			if err := a.httpClient.SendTuple(destWorker, taskID, t, version); err != nil {
				log.Printf("[agent] failed to send tuple %+v → %v: %v", t.ID, taskID, err)
			}
		}
	}

	// 3) Deliver ACK back to upstream task/source (producer)
	if !lastStage {
		if !ok {
			log.Printf("[agent] cannot find upstream worker for tupleID=%+v", t.ID)
			return
		}
	}

	// Send async ACK
	go func() {
		var upstreamWorker core.WorkerInfo
		var ackForSource bool
		if t.ID.Stage == -1 {
			ackForSource = true
		} else {
			ackForSource = false
			upstreamWorker, ok = taskMapCopy[t.ID.Stage][t.ID.TaskIndex]
		}
		if err := a.httpClient.SendTupleAck(upstreamWorker, t.ID, ackForSource); err != nil {
			log.Printf("[agent] failed to send tuple ACK for %v -> %v: %v", t.ID, upstreamWorker, err)
		}
	}()
}

func (a *Agent) HandleTupleAck(req core.TupleAckRequest) error {
	a.mu.Lock()
	_, ok := a.tasks[req.TupleID.ToTaskID()]
	a.mu.Unlock()

	if !ok {
		log.Printf(generic_utils.Red+
			"[worker-agent] no such task %+v to deliver tuple ACK for %+v\n"+
			generic_utils.Reset, req.TupleID.ToTaskID(), req.TupleID)
		return fmt.Errorf("no such task %+v", req.TupleID.ToTaskID())
	}

	// TODO: Compare received tupleID with pending ACKs and mark as done for exactly-once
	return nil
}
