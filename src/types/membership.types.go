package types

import (
	nodeid "hydfs-g33/membership/node"
	"time"
)

// State models liveness state for a given NodeID *within a boot*.
type State uint8

const (
	StateUnknown State = iota
	StateAlive   State = 1
	StateSuspect State = 2
	StateFailed  State = 3
	StateLeft    State = 4
)

func (s State) StateToString() string {
	switch s {
	case StateAlive:
		return "Alive"
	case StateSuspect:
		return "Suspect"
	case StateFailed:
		return "Failed"
	case StateLeft:
		return "Left"
	default:
		return "Unknown"
	}
}

// MemberEntry represents one row in the full membership list.
// Incarnation is the SWIM-style epoch within this boot (NOT in NodeID).
type MemberEntry struct {
	ID          nodeid.NodeID
	Incarnation uint64
	State       State
	LastUpdate  time.Time // Pseudo-heartbeat
}
