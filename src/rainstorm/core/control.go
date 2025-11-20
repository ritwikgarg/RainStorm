// rainstorm/core/control.go
package core

// StartTaskRequest is sent from leader -> worker daemon to start a task process.
type StartTaskRequest struct {
	Task     TaskID   `json:"task"`
	Operator string   `json:"operator"`
	Args     []string `json:"args"`
}

// StopTaskRequest is sent from leader -> worker daemon to stop a task process.
type StopTaskRequest struct {
	Task TaskID `json:"task"`
}

// StopTaskResponse is the worker's reply.
type StopTaskResponse struct {
	OK  bool   `json:"ok"`
	Err string `json:"err,omitempty"`
}

// StartTaskResponse is the worker's reply.
type StartTaskResponse struct {
	OK  bool   `json:"ok"`
	Err string `json:"err,omitempty"`
}

// UpdateRoutingRequest pushes a new routing table to a worker.
type UpdateRoutingRequest struct {
	Version int `json:"version"`
}

// TaskFailedRequest is sent from worker daemon -> leader when a task exits.
type TaskFailedRequest struct {
	WorkerID string `json:"worker_id"`
	Task     TaskID `json:"task"`
	Reason   string `json:"reason"`
}
