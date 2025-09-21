// pkg/protocol/common/inflight.go
package common

import (
	"sync"
	"time"
)

type Inflight struct {
	mu   sync.Mutex
	m    map[uint64]time.Time // nonce -> deadline
	skew time.Duration        // optional fudge for deadlines
}

func NewInflight() *Inflight {
	return &Inflight{
		m: make(map[uint64]time.Time),
	}
}

// Add registers a nonce with a deadline = now + ttl.
func (i *Inflight) Add(nonce uint64, ttl time.Duration) {
	i.mu.Lock()
	i.m[nonce] = time.Now().Add(ttl + i.skew)
	i.mu.Unlock()
}

// Done removes the nonce and returns true if it existed.
func (i *Inflight) Done(nonce uint64) bool {
	i.mu.Lock()
	_, ok := i.m[nonce]
	delete(i.m, nonce)
	i.mu.Unlock()
	return ok
}

// Expired returns a slice of expired nonces and prunes them.
func (i *Inflight) Expired(now time.Time) []uint64 {
	i.mu.Lock()
	defer i.mu.Unlock()
	var out []uint64
	for n, dl := range i.m {
		if now.After(dl) {
			out = append(out, n)
			delete(i.m, n)
		}
	}
	return out
}
