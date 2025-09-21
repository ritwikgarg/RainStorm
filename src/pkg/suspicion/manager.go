// pkg/suspicion/manager.go
package suspicion

import (
	"dgm-g33/pkg/store"
	"time"
)

type Manager struct {
	St       *store.Store
	TSuspect time.Duration // time since last Alive before we mark Suspect
	TFail    time.Duration // time since Suspect before we mark Failed
	TCleanup time.Duration // time since Failed/Left before we delete
	stop     chan struct{}
}

func (m *Manager) Run() {
	m.stop = make(chan struct{})
	tick := time.NewTicker(m.TSuspect / 3)
	defer tick.Stop()
	for {
		select {
		case <-m.stop:
			return
		case <-tick.C:
			m.scanOnce(time.Now())
		}
	}
}

func (m *Manager) Close() { close(m.stop) }

func (m *Manager) scanOnce(now time.Time) {
	entries, _ := m.St.Snapshot() // deep copy; safe to iterate without locks
	for _, e := range entries {
		if e.ID == m.St.SelfID() {
			continue // skip self
		}
		age := now.Sub(e.LastUpdate)

		switch e.State {
		case store.StateAlive:
			if age >= m.TSuspect {
				m.St.ApplyLocked(e.ID, e.Incarnation, store.StateSuspect)
			}

		case store.StateSuspect:
			if age >= m.TFail {
				m.St.ApplyLocked(e.ID, e.Incarnation, store.StateFailed)
			}

		case store.StateFailed, store.StateLeft:
			if age >= m.TCleanup {
				m.St.RemoveEntry(e.ID)
			}
		}
	}
}
