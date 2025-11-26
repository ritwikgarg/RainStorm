package leader

import (
	"rainstorm-g33/rainstorm/core"
)

// ----------------------------------------------------------------------
// Exactly-once state for the Source (on the leader, in-memory only)
// ----------------------------------------------------------------------

// SourceExactlyOnceState tracks pending tuples and last sequence number
// for the Source. This lives only in memory on the leader.
//
// Since the source stream is never killed, we
// don't need to persist this to HyDFS. On restart, a fresh job means a
// fresh SourceExactlyOnceState.
type SourceExactlyOnceState struct {
	JobID string

	// Tuples we have sent downstream but not yet ACKed.
	Pending map[core.TupleID]core.TupleData // TODO: store key/value of the output tuple if we want to resend on restart

	// Highest sequence number assigned so far.
	LastSeq uint64
}

// NewSourceExactlyOnceState constructs the EO state for a given job.
// No HyDFS interaction; everything is in memory for the lifetime of the job.
func NewSourceExactlyOnceState(jobID string) *SourceExactlyOnceState {
	return &SourceExactlyOnceState{
		JobID:   jobID,
		Pending: make(map[core.TupleID]core.TupleData),
		LastSeq: 0,
	}
}

// LogOUTAndMarkPending marks a tuple as sent and pending.
// Previously this also appended to HyDFS; now it's purely in-memory.
func (s *SourceExactlyOnceState) LogOUTAndMarkPending(tid core.TupleID, tupleData core.TupleData) {
	s.Pending[tid] = tupleData
}

// MarkAcked records an ACK for a tuple: just removes it from Pending.
func (s *SourceExactlyOnceState) MarkAcked(tid core.TupleID) {
	delete(s.Pending, tid)
}
