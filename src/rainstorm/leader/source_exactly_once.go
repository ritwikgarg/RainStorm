package leader

import (
	"sync"

	"rainstorm-g33/rainstorm/core"
)

// SourceExactlyOnceState tracks pending tuples and last sequence number
// for the Source. This lives only in memory on the leader.
type SourceExactlyOnceState struct {
	JobID string

	mu sync.Mutex

	// Tuples we have sent downstream but not yet ACKed.
	Pending map[core.TupleID]core.TupleData

	// Highest sequence number assigned so far.
	LastSeq uint64
}

func NewSourceExactlyOnceState(jobID string) *SourceExactlyOnceState {
	return &SourceExactlyOnceState{
		JobID:   jobID,
		Pending: make(map[core.TupleID]core.TupleData),
		LastSeq: 0,
	}
}

// LogOUTAndMarkPending marks a tuple as sent and pending.
func (s *SourceExactlyOnceState) LogOUTAndMarkPending(tid core.TupleID, tupleData core.TupleData) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.Pending[tid] = tupleData
}

// MarkAcked records an ACK for a tuple: just removes it from Pending.
func (s *SourceExactlyOnceState) MarkAcked(tid core.TupleID) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.Pending, tid)
}

// If you have anything that reads LastSeq or Pending directly, wrap it too:
func (s *SourceExactlyOnceState) NextSeq() uint64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.LastSeq++
	return s.LastSeq
}
