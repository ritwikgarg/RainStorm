// rainstorm/leader/leader.go
package leader

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"rainstorm-g33/config"
	nodeid "rainstorm-g33/membership/node"
	store "rainstorm-g33/membership/store"
	"rainstorm-g33/rainstorm/core"
	"sync"
	"sync/atomic"
)

// Leader is the control-plane component of RainStorm.
type Leader struct {
	mu             sync.Mutex
	workers        map[nodeid.NodeID]core.WorkerInfo // map of workers (both key and value are nodeid as of now)
	taskMap        map[int]map[int]core.WorkerInfo   // stage index -> task index -> workerID
	taskMapVersion atomic.Int64                      // increments on every change
	cancel         func()
	NStages        int         // No. of stages in the pipeline
	TasksPerStage  map[int]int // No. of tasks per stage, stage index -> no. of tasks
	JobConfig      core.JobConfig
	// TODO: tasks, routing table, etc.
}

// NewLeader creates a new Leader.
func NewLeader(ctx context.Context, st *store.Store, cfg config.Config) *Leader {
	l := &Leader{
		workers:        make(map[nodeid.NodeID]core.WorkerInfo),
		taskMap:        make(map[int]map[int]core.WorkerInfo),
		taskMapVersion: atomic.Int64{},
		NStages:        cfg.NStages,
		TasksPerStage:  make(map[int]int),
		JobConfig:      cfg.JobConfig,
	}

	oldTaskMap := l.taskMap

	for s := 0; s < cfg.NStages; s++ {
		l.TasksPerStage[s] = cfg.NTasksPerStage // initially set no. of tasks per stage from config
	}

	events, cancel := st.Subscribe(ctx, 32) // buffered; non-blocking
	l.cancel = cancel

	// initial build from the bootstrap event
	firstEv, ok := <-events
	if !ok {
		// store closed or context cancelled; nothing to do
		return l
	}
	l.UpdateWorkersFromMembership(firstEv.Members, firstEv.SelfID)

	l.InitTasks() // initialize tasks after initial membership
	l.CallRPCs(oldTaskMap)

	// Keeps running in the background to update workers on membership changes
	go func() {
		for ev := range events {
			taskUpdates := l.UpdateWorkersFromMembership(ev.Members, ev.SelfID)
			l.ApplyUpdates(taskUpdates)
		}
	}()
	return l
}

// UpdateWorkersFromMembership is called when there is a change in membership
// handles both join and leave events.
func (l *Leader) UpdateWorkersFromMembership(list []store.MemberEntry, selfID nodeid.NodeID) []core.TaskUpdate {
	l.mu.Lock()
	defer l.mu.Unlock()

	workersFromMembership := make(map[nodeid.NodeID]core.WorkerInfo)

	// Update workers based on the new membership list
	for _, member := range list {
		if member.ID == selfID {
			// Skip self
			continue
		}
		workersFromMembership[member.ID] = core.WorkerInfo{NodeID: member.ID}
	}

	taskUpdates := []core.TaskUpdate{}
	// Computer a diff between l.workers and workers to find joins/leaves
	for wid, wInfo := range workersFromMembership {
		if _, exists := l.workers[wid]; !exists {
			// New worker joined
			taskUpdates = append(taskUpdates, core.TaskUpdate{
				Task:       core.TaskID{},
				Status:     core.VMJoined,
				WorkerInfo: wInfo,
			})
		}
	}

	for wid, wInfo := range l.workers {
		if _, exists := workersFromMembership[wid]; !exists {
			// Worker left
			taskUpdates = append(taskUpdates, core.TaskUpdate{
				Task:       core.TaskID{},
				Status:     core.VMLeft,
				WorkerInfo: wInfo,
			})
		}
	}

	l.workers = workersFromMembership
	return taskUpdates
}

// ApplyUpdates handles VM join/leave and task join/leave.
// All rebalancing happens here with minimal movement.
func (l *Leader) ApplyUpdates(updates []core.TaskUpdate) {
	l.mu.Lock()
	defer l.mu.Unlock()

	oldTaskMap := l.taskMap

	for _, u := range updates {
		switch u.Status {
		case core.VMJoined:
			l.handleWorkerJoinWithoutLock(u.WorkerInfo) // TaskID is empty for VM events
		case core.VMLeft:
			l.handleWorkerLeaveWithoutLock(u.WorkerInfo) // TaskID is empty for VM events
		case core.TaskStatusJoined:
			l.handleTaskJoinWithoutLock(u.Task) // WorkerInfo is empty for task events
		case core.TaskStatusLeft:
			l.handleTaskLeaveWithoutLock(u.Task) // WorkerInfo is empty for task events
		case core.TaskStatusFailed:
			oldTaskMap = l.handleTaskFailureWithoutLock(u.Task) // WorkerInfo is empty for task events
		}
	}

	l.taskMapVersion.Store(l.taskMapVersion.Load() + 1) // increment version

	l.CallRPCs(oldTaskMap)
}

// handleWorkerJoinLocked assumes l.mu is already held.
// It keeps existing assignments and only moves minimal tasks to the new worker.
func (l *Leader) handleWorkerJoinWithoutLock(workerInfo core.WorkerInfo) {
	newWorker, ok := l.workers[workerInfo.NodeID]
	if !ok {
		fmt.Errorf("worker %s not found in workers map on join", workerInfo.NodeID)
		return
	}

	// Rebalance each stage individually
	for stage := 0; stage < l.NStages; stage++ {
		l.rebalanceStageOnWorkerJoinWithoutLock(stage, newWorker)
	}
}

// rebalanceStageOnWorkerJoinWithoutLock adjusts assignments for one stage only.
// It only moves tasks from existing workers to newWorker until counts are balanced (max-min <= 1).
func (l *Leader) rebalanceStageOnWorkerJoinWithoutLock(stage int, newWorker core.WorkerInfo) {
	stageTasks, ok := l.taskMap[stage]
	if !ok || len(stageTasks) == 0 {
		fmt.Println("No tasks to rebalance for stage", stage)
		return // nothing to do
	}

	// workerID -> list of task indices
	workerTasks := make(map[nodeid.NodeID][]int)
	for tIdx, w := range stageTasks {
		workerTasks[w.NodeID] = append(workerTasks[w.NodeID], tIdx)
	}
	// Ensure newWorker is in the map
	if _, exists := workerTasks[newWorker.NodeID]; !exists {
		workerTasks[newWorker.NodeID] = []int{}
	}

	// counts for number of tasks per worker for this stage
	counts := make(map[nodeid.NodeID]int)
	for wid, tasks := range workerTasks {
		counts[wid] = len(tasks)
	}

	for {
		var maxW, minW nodeid.NodeID
		maxCount := -1
		minCount := int(^uint(0) >> 1) // max int

		for wid, c := range counts {
			if c > maxCount {
				maxCount = c
				maxW = wid
			}
			if c < minCount {
				minCount = c
				minW = wid
			}
		}

		fmt.Println("Rebalance stage", stage, "maxW:", maxW, "maxCount:", maxCount, "minW:", minW, "minCount:", minCount)

		if maxCount-minCount <= 1 {
			fmt.Println("Rebalance now optimal for stage", stage)
			break
		}
		if maxW == newWorker.NodeID {
			fmt.Println("Max worker is the new worker, stopping rebalance")
			break
		}

		tasksFromMax := workerTasks[maxW]
		if len(tasksFromMax) == 0 {
			fmt.Println("No tasks to move from maxW:", maxW)
			break
		}

		// pop one task from maxW
		tIdx := tasksFromMax[len(tasksFromMax)-1]
		workerTasks[maxW] = tasksFromMax[:len(tasksFromMax)-1]
		workerTasks[newWorker.NodeID] = append(workerTasks[newWorker.NodeID], tIdx)

		counts[maxW]--
		counts[newWorker.NodeID]++
	}

	// write back new assignments
	for wid, tasks := range workerTasks {
		wInfo, ok := l.workers[wid]
		if !ok {
			// worker disappeared mid-rebalance, ignore for now
			fmt.Println("Worker", wid, "not found during rebalance, skipping")
			continue
		}
		for _, tIdx := range tasks {
			stageTasks[tIdx] = wInfo
		}
	}
	l.taskMap[stage] = stageTasks // update the task map for this stage
}

// handleWorkerLeaveWithoutLock assumes l.mu is held.
func (l *Leader) handleWorkerLeaveWithoutLock(workerInfo core.WorkerInfo) {
	// For each stage, collect orphan tasks that were on this worker.
	for stage, stageTasks := range l.taskMap {
		orphanTasks := []int{}
		for tIdx, w := range stageTasks {
			if w.NodeID == workerInfo.NodeID {
				orphanTasks = append(orphanTasks, tIdx)
			}
		}
		if len(orphanTasks) == 0 {
			fmt.Println("No orphan tasks found for worker", workerInfo.NodeID)
			continue
		}

		// Precompute counts for this stage
		counts := make(map[nodeid.NodeID]int)
		for _, w := range stageTasks {
			if w.NodeID == workerInfo.NodeID {
				continue
			}
			counts[w.NodeID]++
		}

		// Ensure all remaining workers are in counts (even if 0)
		for wid := range l.workers {
			if wid == workerInfo.NodeID { // Check if needed
				continue
			}
			if _, ok := counts[wid]; !ok {
				counts[wid] = 0
			}
		}

		// Reassign each orphan to the least-loaded worker
		for _, tIdx := range orphanTasks {
			// find least-loaded worker
			var best nodeid.NodeID
			bestCount := int(^uint(0) >> 1) // max int
			for wid, c := range counts {
				if wid == workerInfo.NodeID {
					continue
				}
				if c < bestCount {
					best = wid
					bestCount = c
				}
			}
			if best == (nodeid.NodeID{}) {
				// should not happen if there are workers
				fmt.Println("No suitable worker found to reassign orphaned task", tIdx, "in stage", stage)
				continue
			}
			wInfo := l.workers[best]
			stageTasks[tIdx] = wInfo
			counts[best]++
		}
		l.taskMap[stage] = stageTasks // Actually update the task map per stage
	}
}

// handleTaskJoinWithoutLock assigns a new logical task to the least-loaded worker.
// Assumes l.mu already held.
// Called only during autoscale UP.
func (l *Leader) handleTaskJoinWithoutLock(t core.TaskID) {
	// Ensure stage map exists
	if _, ok := l.taskMap[t.Stage]; !ok {
		fmt.Println("Creating stage map for stage", t.Stage)
		l.taskMap[t.Stage] = make(map[int]core.WorkerInfo)
	}

	// If it already exists, do nothing.
	if _, exists := l.taskMap[t.Stage][t.Index]; exists {
		fmt.Println("Task", t, "already exists, skipping join")
		return
	}

	if len(l.workers) == 0 {
		// No workers available
		fmt.Println("No workers available to assign task", t)
		return
	}

	// Count tasks per worker for this stage
	counts := make(map[nodeid.NodeID]int)
	for _, w := range l.taskMap[t.Stage] {
		counts[w.NodeID]++
	}

	// Ensure all workers are present in counts
	for wid := range l.workers {
		if _, ok := counts[wid]; !ok {
			counts[wid] = 0
		}
	}

	// Choose least-loaded worker
	var best nodeid.NodeID
	bestCount := int(^uint(0) >> 1)
	for wid, c := range counts {
		if c < bestCount {
			best = wid
			bestCount = c
		}
	}

	if best == (nodeid.NodeID{}) {
		fmt.Println("No suitable worker found to assign task", t)
		return
	}

	l.taskMap[t.Stage][t.Index] = l.workers[best]
}

// handleTaskFailureWithoutLock handles a killed task: it reassigns the same
// logical TaskID to another worker and spins it up again.
// Assumes l.mu already held.
// returns old task map after deleting the failed task.
func (l *Leader) handleTaskFailureWithoutLock(t core.TaskID) map[int]map[int]core.WorkerInfo {
	stageTasks, ok := l.taskMap[t.Stage]
	if !ok {
		// nothing tracked for this stage yet
		fmt.Println("No tasks tracked for stage", t.Stage)
		return nil
	}

	_, ok = stageTasks[t.Index]
	if !ok {
		// no record of this task; nothing to do
		fmt.Println("No record of task", t, "in stage", t.Stage)
		return nil
	}

	// Remove the old assignment (we'll reassign it)
	delete(stageTasks, t.Index)

	// We do this because it is possible that the task gets reassigned to the same worker.
	// Because of this it is possible that the diff computed in CallRPCs does not detect a change.
	// To avoid this, we return the changed task map after removing the killed task.
	taskMapCopy := l.taskMap
	taskMapCopy[t.Stage] = stageTasks

	if len(l.workers) == 0 {
		fmt.Printf("[leader] task %v failed but no workers available\n", t)
		return nil
	}

	// Count tasks per worker for THIS stage, after removing the old assignment
	counts := make(map[nodeid.NodeID]int)
	for _, w := range stageTasks {
		counts[w.NodeID]++
	}
	// Ensure every worker is present in counts (with 0)
	for wid := range l.workers {
		counts[wid] = 0 // default 0 if not present
	}

	// Pick the least-loaded worker
	var best nodeid.NodeID
	bestCount := int(^uint(0) >> 1) // max int
	for wid, c := range counts {
		// If we *don't* want to restart on the same worker, skip:
		// if wid == oldWorker.NodeID { continue }
		if c < bestCount {
			best = wid
			bestCount = c
		}
	}

	if best == (nodeid.NodeID{}) {
		fmt.Printf("[leader] no suitable worker found for task %v\n", t)
		return nil
	}

	newWorkerInfo := l.workers[best]

	// Update the mapping: this logical task still exists, just moved
	stageTasks[t.Index] = newWorkerInfo
	l.taskMap[t.Stage] = stageTasks

	return taskMapCopy
}

// handleTaskLeaveWithoutLock removes a logical task from the map.
// Used only for autoscale DOWN, not for failure.
func (l *Leader) handleTaskLeaveWithoutLock(t core.TaskID) {
	stageTasks, ok := l.taskMap[t.Stage]
	if !ok {
		return
	}
	delete(stageTasks, t.Index)
	// Also update TasksPerStage
	l.TasksPerStage[t.Stage]--
	if l.TasksPerStage[t.Stage] < 0 {
		l.TasksPerStage[t.Stage] = 0
	}
}

// It only does work if taskMap is empty and there are workers.
func (l *Leader) InitTasks() {
	l.mu.Lock()
	defer l.mu.Unlock()

	// If we already have assignments, don't touch them.
	if len(l.taskMap) != 0 {
		return
	}

	if len(l.workers) == 0 {
		fmt.Println("[leader] initTasksLocked: no workers available, skipping initial assignment")
		return
	}

	// Build a slice of workers for round-robin
	workersList := make([]core.WorkerInfo, 0, len(l.workers))
	for _, w := range l.workers {
		workersList = append(workersList, w)
	}
	nWorkers := len(workersList)
	if nWorkers == 0 {
		return
	}

	wIdx := 0

	for stage := 0; stage < l.NStages; stage++ {
		numTasks := l.TasksPerStage[stage]
		if numTasks <= 0 {
			continue
		}

		if _, ok := l.taskMap[stage]; !ok {
			l.taskMap[stage] = make(map[int]core.WorkerInfo, numTasks)
		}

		for tIdx := 0; tIdx < numTasks; tIdx++ {
			worker := workersList[wIdx%nWorkers]
			l.taskMap[stage][tIdx] = worker
			wIdx++
		}
	}
	l.taskMapVersion.Store(l.taskMapVersion.Load() + 1)
}

// CallRPCs sends StartTask/StopTask RPCs to workers based on the diff computed
// This function uses the http client to send requests to workers.
func (l *Leader) CallRPCs(oldTaskMap map[int]map[int]core.WorkerInfo) {

}

// StartTaskOnWorker sends a StartTaskRequest to the given worker.
func (l *Leader) StartTaskOnWorker(worker core.WorkerInfo, req core.StartTaskRequest) error {
	l.mu.Lock()
	worker, ok := l.workers[worker.NodeID]
	l.mu.Unlock()

	if !ok {
		return fmt.Errorf("unknown worker %s", worker)
	}

	body, err := json.Marshal(&req)
	if err != nil {
		return err
	}

	url := fmt.Sprintf("http://%s/start_task", worker.Addr)
	resp, err := http.Post(url, "application/json", bytes.NewReader(body))
	if err != nil {
		return err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("start_task returned status %s", resp.Status)
	}

	var out core.StartTaskResponse
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		return err
	}
	if !out.OK {
		return fmt.Errorf("worker error: %s", out.Err)
	}
	return nil
}
