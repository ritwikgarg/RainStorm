package ring

import (
	"context"
	"fmt"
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

func NewManager(ctx context.Context, st *store.Store, rf int) *Manager {
	m := &Manager{rf: rf}
	events, cancel := st.Subscribe(ctx, 32) // buffered; non-blocking
	m.cancel = cancel

	// initial build
	m.UpdateRingFromMembership(st)

	go func() {
		for range events {
			m.UpdateRingFromMembership(st)
		}
	}()
	return m
}

func (m *Manager) UpdateRingFromMembership(st *store.Store) {
	list, _ := st.Snapshot()
	nodes := make([]Node, 0, len(list))
	for _, e := range list {

		token := ids.NodeToken64(e.ID)
		nodes = append(nodes, Node{NodeID: e.ID, Token: token})
	}
	r := NewRing(nodes)
	m.mu.Lock()
	m.cur = r
	m.mu.Unlock()
	fmt.Printf("[ring] updated: %d nodes\n", r.Len())
	fmt.Printf("[ring] nodes: ")
	for _, n := range r.nodes {
		fmt.Printf(" %s", n.NodeID.NodeIDToString())
	}
	fmt.Println()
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
