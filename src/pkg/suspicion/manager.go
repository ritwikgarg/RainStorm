package suspicion

import (
	"dgm-g33/pkg/store"
	"sync"
	"time"
)

type Manager struct {
	mu       sync.RWMutex // protects TSuspect, TFail, TCleanup
	St       *store.Store
	TSuspect time.Duration // time since last Alive before we mark Suspect
	TFail    time.Duration // time since Suspect before we mark Failed
	TCleanup time.Duration // time since Failed/Left before we delete

	stop chan struct{}
}

func (m *Manager) Run() {
	m.stop = make(chan struct{})

	m.mu.RLock()
	ticker := time.NewTicker(m.TSuspect / 100) // based on initial config
	lastSuspect := m.TSuspect
	m.mu.RUnlock()
	defer ticker.Stop()

	for {
		select {
		case <-m.stop:
			return
		case <-ticker.C:
			now := time.Now()

			// Snapshot values under read lock
			m.mu.RLock()
			suspect := m.TSuspect
			fail := m.TFail
			cleanup := m.TCleanup
			m.mu.RUnlock()

			m.scanOnce(now, suspect, fail, cleanup)

			// If TSuspect changed, reset ticker to new value/3
			if suspect != lastSuspect {
				ticker.Stop()
				ticker = time.NewTicker(suspect / 3)
				lastSuspect = suspect
			}
		}
	}
}

func (m *Manager) Close() { close(m.stop) }

// scanOnce now takes the config values explicitly, so we don’t race on fields
func (m *Manager) scanOnce(now time.Time, tSuspect, tFail, tCleanup time.Duration) {
	entries, _ := m.St.Snapshot() // deep copy; safe to iterate without locks
	for _, e := range entries {
		if e.ID == m.St.SelfID() {
			continue // skip self
		}
		age := now.Sub(e.LastUpdate)

		switch e.State {
		case store.StateAlive:
			if age >= tSuspect {
				m.St.ApplyLocked(e.ID, e.Incarnation, store.StateSuspect)
			}

		case store.StateSuspect:
			if age >= tFail {
				m.St.ApplyLocked(e.ID, e.Incarnation, store.StateFailed)
			}

		case store.StateFailed, store.StateLeft:
			if age >= tCleanup {
				m.St.RemoveEntry(e.ID)
			}
		}
	}
}

// Reconfigure allows updating thresholds safely
func (m *Manager) Reconfigure(suspect, fail, cleanup time.Duration) {
	m.mu.Lock()
	m.TSuspect = suspect
	m.TFail = fail
	m.TCleanup = cleanup
	m.mu.Unlock()
}
