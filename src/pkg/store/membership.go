// pkg/store/membership.go
package store

import (
	nodeid "dgm-g33/pkg/node"
	"fmt"
	"sync"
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

// TODO: Move this to utils pacakge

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
	LastUpdate  time.Time
}

// Store owns the full membership list and conflict resolution.
type Store struct {
	mu      sync.RWMutex
	entries map[string]*MemberEntry // key = ID.EP.EndpointToString() -> Only storing Endpoint as key without Timestamp
	version uint64                  // monotonically increases on any effective change
	selfID  nodeid.NodeID           // Node ID of the local node
}

// New creates an empty Store with the given self node id.
// Seed the table with self as Alive(inc=0) if you like.
func New(self nodeid.NodeID) *Store {
	selfEntry := &MemberEntry{
		ID:          self,
		Incarnation: 100,
		State:       StateAlive,
		LastUpdate:  time.Now(),
	}

	store := &Store{
		entries: make(map[string]*MemberEntry),
		version: 1,
		selfID:  self,
	}

	k := self.EP.EndpointToString()
	store.entries[k] = selfEntry

	return store
}

// --------------------------- Queries ---------------------------

// Snapshot returns a deep copy of the full membership list and the current version.
// Use this to send the entire list over the wire.
func (s *Store) Snapshot() (list []MemberEntry, version uint64) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	fmt.Print(("Store version: "), s.version, "\n")
	entryMap := s.entries
	list = make([]MemberEntry, 0, len(entryMap))
	for _, entry := range entryMap { // entry is a pointer
		fmt.Print(("Entry: "), *entry, "\n")
		list = append(list, *entry) // dereferencing pointer to copy value
	}
	return list, s.version
}

// Size returns number of entries.
func (s *Store) Size() int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	fmt.Print(("Size: "), len(s.entries), "\n")
	return len(s.entries)
}

// Version returns a monotonically increasing counter incremented on effective changes.
// Peers can compare versions to decide whether to re-sync (optional optimization).
func (s *Store) Version() uint64 {
	s.mu.RLock()
	defer s.mu.RUnlock()
	fmt.Print(("Version: "), s.version, "\n")
	return s.version
}

// Get returns a copy of the entry for id if present.
func (s *Store) Get(id nodeid.NodeID) (MemberEntry, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	lookupKey := id.EP.EndpointToString()
	if entry, ok := s.entries[lookupKey]; ok {
		fmt.Print(("Get: "), *entry, "\n")
		return *entry, true // dereference pointer to return value copy
	} else {
		fmt.Print(("Get: not found\n"))
	}
	return MemberEntry{}, false
}

// Self returns current self NodeID and incarnation.
// func (s *Store) Self() (id nodeid.NodeID, inc uint64) {
// 	s.mu.RLock()
// 	defer s.mu.RUnlock()
// 	lookupKey := id.EP.EndpointToString()
// 	if entry, ok := s.entries[lookupKey]; ok {
// 		fmt.Print(("Self: "), entry, "\n")
// 		return entry.ID, entry.Incarnation
// 	} else {
// 		fmt.Print(("Self: not found\n"))
// 	}
// 	return nodeid.NodeID{}, 0
// }

// -------------------- Idempotent Apply APIs --------------------
//
// Conflict resolution policy (within the same NodeID / boot):
//   1) Higher Incarnation wins.
//   2) For equal Incarnation: Alive < Suspect < Failed < Left. (Left is terminal.)
// Across different NodeIDs (same endpoint, different boots):
//   - Prefer newer boot by nodeid.Compare (new boot eclipses old).
//   - Older boot entry should be removed or tombstoned.
//
// All Apply* must be idempotent. If a call makes an effective change, bump s.version.

func (s *Store) apply(incomingNodeID nodeid.NodeID, incomingIncNumber uint64, state State, updateVersion bool) {
	lookupKey := incomingNodeID.EP.EndpointToString()
	now := time.Now()
	if entry, ok := s.entries[lookupKey]; ok {
		entry.LastUpdate = now
		entry.State = state
		entry.Incarnation = incomingIncNumber
		if updateVersion {
			s.version++
		}
		fmt.Printf("Apply: %s updated existing entry: %+v\n", state.StateToString(), *entry)
	} else {
		fmt.Print("Entry not found \n")
	}
}

func (s *Store) ApplyLocked(incomingNodeID nodeid.NodeID, incomingIncNumber uint64, state State) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.apply(incomingNodeID, incomingIncNumber, state, true)
}

// func (s *Store) applyAlive(incomingNodeID nodeid.NodeID, incomingIncNumber uint64) {
// 	lookupKey := incomingNodeID.EP.EndpointToString()
// 	now := time.Now()
// 	if entry, ok := s.entries[lookupKey]; ok {
// 		entry.LastUpdate = now
// 		entry.State = StateAlive
// 		entry.Incarnation = incomingIncNumber
// 		s.version++
// 		fmt.Print(("ApplyAlive: updated existing entry: "), *entry, "\n")
// 	} else {
// 		fmt.Print("Entry not found \n")
// 	}
// }

// func (s *Store) applySuspect(incomingNodeID nodeid.NodeID, incomingIncNumber uint64) {
// 	lookupKey := incomingNodeID.EP.EndpointToString()
// 	now := time.Now()
// 	if entry, ok := s.entries[lookupKey]; ok {
// 		entry.LastUpdate = now
// 		entry.State = StateSuspect
// 		entry.Incarnation = incomingIncNumber
// 		s.version++
// 		fmt.Print(("ApplySuspect: updated existing entry: "), *entry, "\n")
// 	} else {
// 		fmt.Print("Entry not found \n")
// 	}
// }

// func (s *Store) applyFailed(incomingNodeID nodeid.NodeID, incomingIncNumber uint64) {
// 	lookupKey := incomingNodeID.EP.EndpointToString()
// 	now := time.Now()
// 	if entry, ok := s.entries[lookupKey]; ok {
// 		entry.LastUpdate = now
// 		entry.State = StateFailed
// 		entry.Incarnation = incomingIncNumber
// 		s.version++
// 		fmt.Print(("ApplyFailed: updated existing entry: "), *entry, "\n")
// 	} else {
// 		fmt.Print("Entry not found \n")
// 	}
// }

// func (s *Store) applyLeft(incomingNodeID nodeid.NodeID, incomingIncNumber uint64) {
// 	lookupKey := incomingNodeID.EP.EndpointToString()
// 	now := time.Now()
// 	if entry, ok := s.entries[lookupKey]; ok {
// 		entry.LastUpdate = now
// 		entry.State = StateLeft
// 		entry.Incarnation = incomingIncNumber
// 		s.version++
// 		fmt.Print(("ApplyLeft: updated existing entry: "), *entry, "\n")
// 	} else {
// 		fmt.Print("Entry not found \n")
// 	}
// }

// Delete removes an entry (used after suspicion/leave grace period).
func (s *Store) RemoveEntry(incomingNodeID nodeid.NodeID) {
	lookupKey := incomingNodeID.EP.EndpointToString()
	if entry, ok := s.entries[lookupKey]; ok {
		delete(s.entries, lookupKey)
		s.version++
		fmt.Print(("Entry deleted: "), *entry, "\n")
	} else {
		fmt.Print("Entry not found \n")
	}
}

// NormalizeBoot resolves cases where two NodeIDs for the same endpoint exist.
// Keep the newer boot (by nodeid.Compare) and drop the older.
func (s *Store) normalizeBoot(newMemberEntry MemberEntry) {
	lookupKey := newMemberEntry.ID.EP.EndpointToString()
	s.entries[lookupKey] = &newMemberEntry
	s.version++
	fmt.Print("Boot of incoming entry node is newer, replacing old entry with the new one \n")
}

// ----------------------- Self operations -----------------------

// SelfBumpIncarnation increments this node’s incarnation to refute suspicion.
// Returns the new incarnation.
func (s *Store) selfBumpIncarnation() {
	lookupKey := s.selfID.EP.EndpointToString()
	if entry, ok := s.entries[lookupKey]; ok {
		entry.Incarnation++
		entry.LastUpdate, entry.State = time.Now(), StateAlive // Refuting suspicion, mark self as Alive
		s.version++
		fmt.Print(("SelfBumpIncarnation: new incarnation: "), entry.Incarnation, "\n")
	} else {
		fmt.Print("Self entry not found \n")
	}
}

// SetSelfState allows voluntary leave, etc., for the local node.
func (s *Store) SetSelfState(st State) {
	s.mu.Lock()
	defer s.mu.Unlock()
	lookupKey := s.selfID.EP.EndpointToString()
	if entry, ok := s.entries[lookupKey]; ok {
		entry.State, entry.LastUpdate = st, time.Now()
		s.version++
		fmt.Print(("SetSelfState: new state: "), entry.State, "\n")
	} else {
		fmt.Print("Self entry not found \n")
	}
}

// ------------------- Incoming entry handler -------------------

func (s *Store) updateMemberEntry(incomingMemberEntry MemberEntry) {
	// First compare incarnation numbers (higher incarnation wins)
	// If incarnation numbers are equal, use state precedence: Failed > Suspect > Alive
	lookupKey := incomingMemberEntry.ID.EP.EndpointToString()
	if existingEntry, ok := s.entries[lookupKey]; ok {
		// Checking for stale entry in membership list
		if incomingMemberEntry.ID.TimeStamp > existingEntry.ID.TimeStamp {
			// Same endpoint but different boot times, use NormalizeBoot to insert newer boot
			s.normalizeBoot(incomingMemberEntry)
			return
		}
		if incomingMemberEntry.ID.TimeStamp < existingEntry.ID.TimeStamp {
			// Existing entry is from a newer boot, ignore incoming entry
			return
		}
		// Same boot, first compare incarnation
		if incomingMemberEntry.Incarnation > existingEntry.Incarnation {
			// Incoming incarnation is higher, replace existing entry
			incomingMemberEntry.LastUpdate = time.Now()
			s.entries[lookupKey] = &incomingMemberEntry
			s.version++
			return
		}
		if incomingMemberEntry.Incarnation == existingEntry.Incarnation {
			// Incarnation equal, use state precedence
			if int(incomingMemberEntry.State) > int(existingEntry.State) {
				switch incomingMemberEntry.State {
				case StateSuspect:
					if incomingMemberEntry.ID == s.selfID {
						// If the incoming entry is for self, bump incarnation to refute suspicion
						s.selfBumpIncarnation()
						return
					}
					s.apply(incomingMemberEntry.ID, incomingMemberEntry.Incarnation, StateSuspect, true)
					return
				case StateFailed:
					s.apply(incomingMemberEntry.ID, incomingMemberEntry.Incarnation, StateFailed, true)
					return
				case StateLeft:
					s.apply(incomingMemberEntry.ID, incomingMemberEntry.Incarnation, StateLeft, true)
					return
				}
				return
			} else if (int(incomingMemberEntry.State) == int(existingEntry.State)) && (incomingMemberEntry.State == StateAlive) {
				s.apply(incomingMemberEntry.ID, incomingMemberEntry.Incarnation, StateAlive, false) // No version bump for Alive->Alive (heartbeat)
			}
		}
	} else {
		// New entry, add it to the membership list
		incomingMemberEntry.LastUpdate = time.Now()
		s.entries[lookupKey] = &incomingMemberEntry
		s.version++
		return
	}
}

// MergeFullList merges an incoming full membership list into the local store
func (s *Store) MergeFullList(incomingList []MemberEntry) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, incomingEntry := range incomingList {
		s.updateMemberEntry(incomingEntry)
	}
}

// // -------------------- Full-list wire helpers -------------------
// //
// // Since you’re sending the full list (not deltas), add encode/decode helpers
// // here or in pkg/wire to serialize the entire membership list.
// //
// // Keep MTU in mind if you send over UDP—chunk/segment if needed.

// type FullList struct {
// 	Version uint64
// 	Entries []MemberEntry
// }

// // EncodeFull marshals the full list for the wire (choose msgpack/protobuf/json).
// func (s *Store) EncodeFull() ([]byte, error) {
// 	// TODO: Snapshot(); encode; return bytes
// 	return nil, nil
// }

// // DecodeAndReplace replaces the current table with the provided full list,
// // applying conflict rules vs. local self if necessary. Bumps version.
// func (s *Store) DecodeAndReplace(b []byte) error {
// 	// TODO: decode FullList; replace state; bump version
// 	return nil
// }
