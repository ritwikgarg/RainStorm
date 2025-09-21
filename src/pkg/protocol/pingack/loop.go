// pkg/protocol/pingack/loop.go
package pingack

import (
	"dgm-g33/pkg/protocol/common"
	"dgm-g33/pkg/store"
	"dgm-g33/pkg/transport"
	"dgm-g33/pkg/wire"
	"math/rand"
	"time"
)

type Loop struct {
	St    *store.Store
	Net   *transport.UDP
	Peers []string // "ip:port"

	// timings
	PingEvery  time.Duration
	AckTimeout time.Duration

	// testing knobs
	DropRateRecv float64 // simulate receiver-side drop

	// internal
	inflight *common.Inflight
	stop     chan struct{}
}

func New(st *store.Store, net *transport.UDP, peers []string, pingEvery, ackTimeout time.Duration) *Loop {
	return &Loop{
		St:         st,
		Net:        net,
		Peers:      peers,
		PingEvery:  pingEvery,
		AckTimeout: ackTimeout,
		inflight:   common.NewInflight(),
		stop:       make(chan struct{}),
	}
}

// Run starts recv and send loops.
func (l *Loop) Run(recvBuf int) {
	go l.recvLoop(recvBuf)
	go l.pingLoop()
}
func (l *Loop) Close() { close(l.stop) }

func (l *Loop) recvLoop(recvBuf int) {
	buf := make([]byte, recvBuf)
	for {
		n, from, err := l.Net.Read(buf)
		if err != nil {
			return
		}
		if l.shouldDrop() {
			continue
		}

		msg, err := wire.DecodeMessage(buf[:n])
		if err != nil {
			continue
		}

		switch msg.Type {
		case wire.MsgPing:
			// Merge sender's view then reply ACK (echo nonce).
			l.St.MergeFullList(msg.List)

			membershipList, _ := l.St.Snapshot()

			reply := wire.Message{
				Type:  wire.MsgAck,
				Nonce: msg.Nonce,
				List:  membershipList,
			}
			b, _ := wire.EncodeMessage(reply)
			_ = l.Net.WriteTo(b, from)

		case wire.MsgAck:
			// Complete inflight ping, merge peer's view.
			_ = l.inflight.Done(msg.Nonce)
			l.St.MergeFullList(msg.List)

		case wire.MsgGossip:
			// If mixing protocols, accept gossip too.
			l.St.MergeFullList(msg.List)
		}
	}
}

func (l *Loop) pingLoop() {
	ticker := time.NewTicker(l.PingEvery)
	defer ticker.Stop()

	for range ticker.C {
		peer := common.NextPeer(l.Peers)
		if peer == "" {
			continue
		}
		to := common.MustResolve(peer)
		if to == nil {
			continue
		}

		membershipList, _ := l.St.Snapshot()

		nonce := rand.Uint64()
		ping := wire.Message{
			Type:  wire.MsgPing,
			Nonce: nonce,
			List:  membershipList,
		}
		b, _ := wire.EncodeMessage(ping)
		_ = l.Net.WriteTo(b, to)

		// Track ping for timeout (optional: use a separate goroutine to reap).
		l.inflight.Add(nonce, l.AckTimeout)
		// TODO: scan for expired nonces and mark suspects here or in a separate ticker:
		// for _, n := range l.inflight.Expired(time.Now()) { /* handle timeout */ }
	}
}

func (l *Loop) shouldDrop() bool {
	return l.DropRateRecv > 0 && rand.Float64() < l.DropRateRecv
}
