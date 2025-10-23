package ring

import (
	"context"
	ids "hydfs-g33/hydfs/utils"
	store "hydfs-g33/membership/store"
	"sync"
)

type Manager struct {
	mu     sync.RWMutex
	cur    *Ring
	rf     int
	cancel func()
}

func NewManager(ctx context.Context, mem *store.Store, rf int) *Manager {
	m := &Manager{rf: rf}
	events, cancel := mem.Subscribe(ctx, 32) // buffered; non-blocking
	m.cancel = cancel

	// initial build
	m.UpdateRingFromMembership(mem)

	go func() {
		for range events {
			m.UpdateRingFromMembership(mem)
		}
	}()
	return m
}

func (m *Manager) UpdateRingFromMembership(mem *store.Store) {
	list, _ := mem.Snapshot()
	nodes := make([]Node, 0, len(list))
	for _, e := range list {

		token := ids.NodeToken64(e.ID)
		nodes = append(nodes, Node{NodeID: e.ID, Token: token})
	}
	r := NewRing(nodes)
	m.mu.Lock()
	m.cur = r
	m.mu.Unlock()
}

func (m *Manager) Ring() *Ring {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.cur
}

func (m *Manager) RF() int { return m.rf }

func (m *Manager) Close() {
	if m.cancel != nil {
		m.cancel()
	}
}
