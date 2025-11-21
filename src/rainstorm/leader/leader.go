// rainstorm/leader/leader.go
package leader

import (
	"context"
	"fmt"
	"log"
	"rainstorm-g33/config"
	nodeid "rainstorm-g33/membership/node"
	store "rainstorm-g33/membership/store"
	"rainstorm-g33/rainstorm/cmd/client"
	"rainstorm-g33/rainstorm/cmd/server"
	"rainstorm-g33/rainstorm/core"
	generic_utils "rainstorm-g33/utils"
	"sync"
	"sync/atomic"
)

// Leader is the control-plane component of RainStorm.
type Leader struct {
	mu             sync.Mutex
	workers        map[nodeid.NodeID]core.WorkerInfo // map of workers (both key and value are nodeid as of now)
	taskMap        map[int]map[int]core.WorkerInfo   // stage index -> task index -> workerID
	taskMapVersion atomic.Int64                      // increments on every change
	httpClient     *client.HTTPClient
	cancel         func()
	NStages        int         // No. of stages in the pipeline
	TasksPerStage  map[int]int // No. of tasks per stage, stage index -> no. of tasks
	JobConfig      core.JobConfig
	Handlers       server.Handlers
}

// NewLeader creates a new Leader.
func NewLeader(ctx context.Context, st *store.Store, httpClient *client.HTTPClient, cfg config.Config) *Leader {
	l := &Leader{
		workers:        make(map[nodeid.NodeID]core.WorkerInfo),
		taskMap:        make(map[int]map[int]core.WorkerInfo),
		taskMapVersion: atomic.Int64{},
		httpClient:     httpClient,
		NStages:        cfg.NStages,
		TasksPerStage:  make(map[int]int),
		JobConfig:      cfg.JobConfig,
	}

	for s := 0; s < cfg.NStages; s++ {
		l.TasksPerStage[s] = cfg.NTasksPerStage // initially set no. of tasks per stage from config
	}

	l.Handlers = server.Handlers{
		OnTaskFailed: l.OnTaskFailed,
		// OnStart/OnStop can be nil on leader
	}

	events, cancel := st.Subscribe(ctx, 32) // buffered; non-blocking
	l.cancel = cancel

	// initial build from the bootstrap event
	firstEv, ok := <-events
	if !ok {
		// store closed or context cancelled; nothing to do
		return l
	}
	_ = l.UpdateWorkersFromMembership(firstEv.Members, firstEv.SelfID)

	// Initial task assignment: old map is empty, new map is after InitTasks
	oldTaskMap := make(map[int]map[int]core.WorkerInfo)
	l.InitTasks() // Initial assignment
	l.mu.Lock()
	newTaskMap := l.cloneTaskMapWithoutLock()
	l.mu.Unlock()
	l.CallRPCs(oldTaskMap, newTaskMap)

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

	log.Printf("[leader] membership changed, updating workers.\n")
	// Print only new workers
	for wid, wInfo := range workersFromMembership {
		if _, exists := l.workers[wid]; !exists {
			log.Printf("[leader] new worker joined: %+v\n\n", wInfo)
		}
	}

	taskUpdates := []core.TaskUpdate{}
	// Computer a diff between l.workers and workers to find joins/leaves
	for wid, wInfo := range workersFromMembership {
		if _, exists := l.workers[wid]; !exists {
			// New worker joined
			taskUpdates = append(taskUpdates, core.TaskUpdate{
				TaskID:     core.TaskID{},
				Status:     core.VMJoined,
				WorkerInfo: wInfo,
			})
		}
	}

	for wid, wInfo := range l.workers {
		if _, exists := workersFromMembership[wid]; !exists {
			// Worker left
			taskUpdates = append(taskUpdates, core.TaskUpdate{
				TaskID:     core.TaskID{},
				Status:     core.VMLeft,
				WorkerInfo: wInfo,
			})
		}
	}

	log.Printf(generic_utils.Yellow+"[leader] computed %d task updates from membership change\n"+generic_utils.Reset, len(taskUpdates))
	// Also print the updates
	for _, tu := range taskUpdates {
		log.Printf("[leader] task update: %+v\n", tu)
	}
	log.Println()

	l.workers = workersFromMembership
	return taskUpdates
}

// ----------------------- Task failure handling ----------------------
func (l *Leader) OnTaskFailed(req core.TaskFailedRequest) error {
	log.Printf("[leader] received task_failed: task=%+v worker=%+v reason=%s\n",
		req.TaskID, req.WorkerInfo, req.Reason)

	updates := []core.TaskUpdate{
		{
			TaskID:     req.TaskID,
			Status:     core.TaskStatusFailed,
			WorkerInfo: req.WorkerInfo,
		},
	}

	l.ApplyUpdates(updates)
	return nil
}

// ApplyUpdates handles VM join/leave and task join/leave.
// All rebalancing happens here with minimal movement.
func (l *Leader) ApplyUpdates(updates []core.TaskUpdate) {
	l.mu.Lock()

	// snapshot BEFORE changes
	oldTaskMap := l.cloneTaskMapWithoutLock()

	for _, u := range updates {
		switch u.Status {
		case core.VMJoined:
			l.handleWorkerJoinWithoutLock(u.WorkerInfo) // TaskID is empty for VM events
		case core.VMLeft:
			l.handleWorkerLeaveWithoutLock(u.WorkerInfo) // TaskID is empty for VM events
		case core.TaskStatusJoined:
			l.handleTaskJoinWithoutLock(u.TaskID) // WorkerInfo is empty for task events
		case core.TaskStatusLeft:
			l.handleTaskLeaveWithoutLock(u.TaskID) // WorkerInfo is empty for task events
		case core.TaskStatusFailed:
			if m := l.handleTaskFailureWithoutLock(u.TaskID); m != nil {
				oldTaskMap = m
			} // WorkerInfo is empty for task events
		}
	}

	l.taskMapVersion.Add(1) // increment version

	// snapshot AFTER changes
	newTaskMap := l.cloneTaskMapWithoutLock()

	l.mu.Unlock()

	// Log task map after updates
	log.Printf(generic_utils.Yellow + "\n[leader] taskMap after applying updates:\n" + generic_utils.Reset)
	for stage, tasks := range newTaskMap {
		log.Printf("[leader] stage %d:\n", stage)
		for taskID, workerInfo := range tasks {
			log.Printf("  Task: %d, Worker: %s\n", taskID, generic_utils.ResolveDNSFromIP(workerInfo.NodeID.NodeIDToString()))
		}
	}

	l.CallRPCs(oldTaskMap, newTaskMap)
}

// ---------------------- Worker join / leave ----------------------

// handleWorkerJoinLocked assumes l.mu is already held.
// It keeps existing assignments and only moves minimal tasks to the new worker.
func (l *Leader) handleWorkerJoinWithoutLock(workerInfo core.WorkerInfo) {
	newWorker, ok := l.workers[workerInfo.NodeID]
	if !ok {
		log.Printf("worker %s not found in workers map on join", workerInfo.NodeID.NodeIDToString())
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
		// Bootstrap case: no tasks assigned yet for this stage to any worker
		numTasks := l.TasksPerStage[stage]
		if numTasks <= 0 {
			log.Println("No tasks configured for stage", stage)
			return
		}

		if !ok {
			stageTasks = make(map[int]core.WorkerInfo, numTasks)
			l.taskMap[stage] = stageTasks
		}

		for tIdx := 0; tIdx < numTasks; tIdx++ {
			stageTasks[tIdx] = newWorker
		}
		log.Printf("[leader] assigned %d tasks in stage %d to new worker %v\n",
			numTasks, stage, newWorker.NodeID)
		return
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

		log.Println("Rebalance stage", stage, "maxW:", generic_utils.ResolveDNSFromIP(maxW.NodeIDToString()), "maxCount:", maxCount, "minW:", generic_utils.ResolveDNSFromIP(minW.NodeIDToString()), "minCount:", minCount)

		if maxCount-minCount <= 1 {
			log.Println("Rebalance now optimal for stage", stage)
			break
		}
		if maxW == newWorker.NodeID {
			log.Println("Max worker is the new worker, stopping rebalance")
			break
		}

		tasksFromMax := workerTasks[maxW]
		if len(tasksFromMax) == 0 {
			log.Println("No tasks to move from maxW:", generic_utils.ResolveDNSFromIP(maxW.NodeIDToString()))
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
			log.Println("Worker", generic_utils.ResolveDNSFromIP(wid.NodeIDToString()), "not found during rebalance, skipping")
			continue
		}
		for _, tIdx := range tasks {
			stageTasks[tIdx] = wInfo
		}
	}
	l.taskMap[stage] = stageTasks // update the task map for this stage

	// Log taskMap
	log.Printf("taskMap after rebalance for stage %d: %+v\n", stage, l.taskMap[stage])
	// Print all workers for this stage and their tasks
	for wid, tasks := range workerTasks {
		log.Printf("Worker %s has tasks %v in stage %d\n", generic_utils.ResolveDNSFromIP(wid.NodeIDToString()), tasks, stage)
	}
	log.Println()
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
			log.Println("No orphan tasks found for worker", workerInfo.NodeID)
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
				log.Println("No suitable worker found to reassign orphaned task", tIdx, "in stage", stage)
				continue
			}
			wInfo := l.workers[best]
			stageTasks[tIdx] = wInfo
			counts[best]++
		}
		l.taskMap[stage] = stageTasks // Actually update the task map per stage
	}
}

// ---------------------- Task join / leave / failure ----------------------

// handleTaskJoinWithoutLock assigns a new logical task to the least-loaded worker.
// Assumes l.mu already held.
// Called only during autoscale UP.
func (l *Leader) handleTaskJoinWithoutLock(t core.TaskID) {
	// Ensure stage map exists
	if _, ok := l.taskMap[t.Stage]; !ok {
		log.Println("Creating stage map for stage", t.Stage)
		l.taskMap[t.Stage] = make(map[int]core.WorkerInfo)
	}

	// If it already exists, do nothing.
	if _, exists := l.taskMap[t.Stage][t.Index]; exists {
		log.Println("Task", t, "already exists, skipping join")
		return
	}

	if len(l.workers) == 0 {
		// No workers available
		log.Println("No workers available to assign task", t)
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
		log.Println("No suitable worker found to assign task", t)
		return
	}

	l.taskMap[t.Stage][t.Index] = l.workers[best]
}

// handleTaskFailureWithoutLock handles a killed task: it reassigns the same
// logical TaskID to (possibly) another worker. It also returns an "oldTaskMap"
// snapshot taken after deleting the task but before reassigning, so the diff
// will always see a change and trigger RPC even if the task is restarted on the same worker.
func (l *Leader) handleTaskFailureWithoutLock(t core.TaskID) map[int]map[int]core.WorkerInfo {
	stageTasks, ok := l.taskMap[t.Stage]
	if !ok {
		// nothing tracked for this stage yet
		log.Println("No tasks tracked for stage", t.Stage)
		return nil
	}

	_, ok = stageTasks[t.Index]
	if !ok {
		// no record of this task; nothing to do
		log.Println("No record of task", t, "in stage", t.Stage)
		return nil
	}

	// Remove the old assignment (we'll reassign it)
	delete(stageTasks, t.Index)

	// We do this because it is possible that the task gets reassigned to the same worker.
	// Because of this it is possible that the diff computed in CallRPCs does not detect a change.
	// To avoid this, we return the changed task map after removing the killed task.
	oldSnapshot := l.cloneTaskMapWithoutLock()

	if len(l.workers) == 0 {
		log.Printf("[leader] task %v failed but no workers available\n", t)
		return oldSnapshot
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
		log.Printf("[leader] no suitable worker found for task %v\n", t)
		return oldSnapshot
	}

	newWorkerInfo := l.workers[best]

	// Update the mapping: this logical task still exists, just moved
	stageTasks[t.Index] = newWorkerInfo
	l.taskMap[t.Stage] = stageTasks

	return oldSnapshot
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

// ---------------------- Initialization ----------------------

// It only does work if taskMap is empty and there are workers.
func (l *Leader) InitTasks() {
	l.mu.Lock()
	defer l.mu.Unlock()

	// If we already have assignments, don't touch them.
	if len(l.taskMap) != 0 {
		return
	}

	if len(l.workers) == 0 {
		log.Println("[leader] initTasks: no workers available, dummy initial assignment")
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

	l.taskMapVersion.Add(1) // increment version
}

// ---------------------- Diff + planning ----------------------

// buildPlan computes Start/Stop actions needed to go from old -> new.
func (l *Leader) buildPlan(
	oldMap, newMap map[int]map[int]core.WorkerInfo,
) []client.PlanAction {

	plan := []client.PlanAction{}

	// helper to get worker from nested map
	get := func(m map[int]map[int]core.WorkerInfo, stage, idx int) (core.WorkerInfo, bool) {
		stageTasks, ok := m[stage]
		if !ok {
			return core.WorkerInfo{}, false
		}
		w, ok := stageTasks[idx]
		return w, ok
	}

	type key struct{ stage, idx int } //TODO: check if can be replaced with core.TaskID
	keys := make(map[key]struct{})

	for stage, stageTasks := range oldMap {
		for idx := range stageTasks {
			keys[key{stage, idx}] = struct{}{}
		}
	}
	for stage, stageTasks := range newMap {
		for idx := range stageTasks {
			keys[key{stage, idx}] = struct{}{}
		}
	}

	for k := range keys {
		// Checks which node was/is the old and new worker for this task
		oldW, oldOK := get(oldMap, k.stage, k.idx)
		newW, newOK := get(newMap, k.stage, k.idx)

		t := core.TaskID{Stage: k.stage, Index: k.idx}

		// look up operator/args from JobConfig for this stage
		sc, ok := l.JobConfig.Stages[t.Stage]
		if !ok {
			log.Println("[leader] buildPlan: no stage config found for stage", t.Stage)
			continue
		}
		op := sc.Operator
		args := sc.Args
		logPath := l.logPathForTask(t)

		switch {
		case oldOK && !newOK:
			// Task removed: Stop on old worker
			plan = append(plan, client.PlanAction{
				Worker: oldW,
				Task:   t,
				Action: client.ActionStop,
				// Operator/Args/LogPath not needed for stop
			})

		case !oldOK && newOK:
			// Task added: Start on new worker
			plan = append(plan, client.PlanAction{
				Worker:   newW,
				Task:     t,
				Action:   client.ActionStart,
				Operator: op,
				Args:     args,
				LogPath:  logPath,
			})

		case oldOK && newOK && oldW.NodeID != newW.NodeID:
			// Task moved: Stop old, Start new
			plan = append(plan,
				client.PlanAction{
					Worker: oldW,
					Task:   t,
					Action: client.ActionStop,
				},
				client.PlanAction{
					Worker:   newW,
					Task:     t,
					Action:   client.ActionStart,
					Operator: op,
					Args:     args,
					LogPath:  logPath,
				},
			)
		default:
			// same worker -> no change
		}
	}

	return plan
}

// CallRPCs builds a plan from old/new maps and sends it via the HTTP client
// (http_client.go) in separate goroutines.
func (l *Leader) CallRPCs(
	oldTaskMap, newTaskMap map[int]map[int]core.WorkerInfo,
) {
	plan := l.buildPlan(oldTaskMap, newTaskMap)
	if len(plan) == 0 {
		return
	}

	// Log the plan
	log.Printf(generic_utils.Yellow+"[leader] executing plan with %d actions\n"+generic_utils.Reset, len(plan))
	for _, action := range plan {
		log.Printf(generic_utils.Yellow + "[leader] plan action: \n" + generic_utils.Reset)
		// Print action details
		log.Printf("  Worker: %s\n", generic_utils.ResolveDNSFromIP(action.Worker.NodeID.NodeIDToString()))
		log.Printf("  Task: %+v\n", action.Task)
		log.Printf("  Action: %v\n", action.Action)
		if action.Action == client.ActionStart {
			log.Printf("  Operator: %s\n", action.Operator)
			log.Printf("  Args: %v\n", action.Args)
			log.Printf("  LogPath: %s\n", action.LogPath)
		}
		log.Println()
	}

	results := l.httpClient.SendPlan(plan)

	// Handle failures: revert the taskMap for actions that failed.
	l.rollbackFailedActions(oldTaskMap, newTaskMap, results)
}

// rollbackFailedActions reverts l.taskMap for any actions that failed in results.
func (l *Leader) rollbackFailedActions(
	oldMap, newMap map[int]map[int]core.WorkerInfo,
	results []client.ActionResult,
) {
	l.mu.Lock()
	defer l.mu.Unlock()

	for _, res := range results {
		if res.Err == nil {
			continue
		}

		// Log rollback attempt
		log.Printf(generic_utils.Red+"[leader] rolling back failed action %+v: error=%v\n"+generic_utils.Reset, res.Action, res.Err)

		// Action failed: revert l.taskMap for this task
		p := res.Action
		t := p.Task

		oldStageTasks, oldStageOK := oldMap[t.Stage]
		oldWorker, oldHas := func() (core.WorkerInfo, bool) {
			if !oldStageOK {
				return core.WorkerInfo{}, false
			}
			w, ok := oldStageTasks[t.Index]
			return w, ok
		}()

		// Ensure stage map exists in current taskMap if needed
		if _, ok := l.taskMap[t.Stage]; !ok {
			l.taskMap[t.Stage] = make(map[int]core.WorkerInfo)
		}

		switch p.Action {
		case client.ActionStart:
			// Start failed: revert to old assignment.
			if oldHas {
				l.taskMap[t.Stage][t.Index] = oldWorker
			} else {
				// Task didn't exist before; remove from map if present.
				delete(l.taskMap[t.Stage], t.Index)
			}
			log.Printf("[leader] rollback: start failed for task %+v, restored old mapping\n", t)

		case client.ActionStop:
			// Stop failed: revert to old assignment (task still running on old worker).
			if oldHas {
				l.taskMap[t.Stage][t.Index] = oldWorker
			} else {
				delete(l.taskMap[t.Stage], t.Index)
			}
			log.Printf("[leader] rollback: stop failed for task %+v, restored old mapping\n", t)
		}
	}

	// Bump version again to reflect rollback
	l.taskMapVersion.Add(1)
}

// cloneTaskMapLocked makes a deep copy of l.taskMap.
// Caller MUST hold l.mu.
func (l *Leader) cloneTaskMapWithoutLock() map[int]map[int]core.WorkerInfo {
	copy := make(map[int]map[int]core.WorkerInfo, len(l.taskMap))
	for stage, tasks := range l.taskMap {
		stageCopy := make(map[int]core.WorkerInfo, len(tasks))
		for idx, w := range tasks {
			stageCopy[idx] = w
		}
		copy[stage] = stageCopy
	}
	return copy
}

// logPathForTask returns a stable HyDFS log path for this task.
func (l *Leader) logPathForTask(t core.TaskID) string {
	return fmt.Sprintf("/rainstorm/logs/stage_%d_task_%d.log", t.Stage, t.Index)
}
