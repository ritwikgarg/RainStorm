// pkg/protocol/pingack/loop.go
package pingack

import (
	"dgm-g33/pkg/protocol/common"
	"dgm-g33/pkg/store"
	"dgm-g33/pkg/transport"
	"dgm-g33/pkg/wire"
	"log"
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
	// TODO: add PingFanout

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
	// Separate gorountine for recv and send.
	go l.recvLoop(recvBuf)
	go l.pingLoop()
}
func (l *Loop) Close() { close(l.stop) }

func (l *Loop) recvLoop(recvBuf int) {
	buf := make([]byte, recvBuf)
	for {
		n, from, err := l.Net.Read(buf)
		if err != nil {
			log.Println("read error in pingack recv loop:", err)
			return
		}
		// simulate packet drop on recv side based on DropRateRecv
		if l.shouldDrop() {
			continue
		}

		msg, err := wire.DecodeMessage(buf[:n])
		if err != nil {
			log.Println("decode error in pingack recv loop:", err)
			continue
		}

		withTS := l.St.ConvertFromWithoutTimestamps(msg.List)
		switch msg.Type {
		case wire.MsgPing:
			// Merge sender's view then reply ACK (echo nonce).

			l.St.MergeFullList(withTS)           // Updating membership list
			membershipList, _ := l.St.Snapshot() // Taking a snapshot of updated membership list for further dissemination
			withoutTS := l.St.ConvertToWithoutTimestamps(membershipList)

			reply := wire.Message{
				Type:  wire.MsgAck,
				Nonce: msg.Nonce,
				List:  withoutTS,
			}
			b, _ := wire.EncodeMessage(reply)
			_ = l.Net.WriteTo(b, from)

		case wire.MsgAck:
			// Complete inflight ping, merge peer's view.
			_ = l.inflight.Done(msg.Nonce)
			l.St.MergeFullList(withTS)

		// TODO: How to handle protocol change - accept a special message to change the protocol?
		// TODO: Keep this message type as a case or not?
		case wire.MsgGossip:
			// If mixing protocols, accept gossip too.
			l.St.MergeFullList(withTS)
		}
	}
}

func (l *Loop) pingLoop() {
	ticker := time.NewTicker(l.PingEvery)
	defer ticker.Stop()

	// Optional: separate ticker to reap timeouts.
	// var reap *time.Ticker
	// if l.AckTimeout > 0 {
	// 	reap = time.NewTicker(l.AckTimeout / 2)
	// 	defer reap.Stop()
	// }

	for {
		select {
		case <-l.stop:
			return

		case <-ticker.C:
			// Send a ping to one (or fanout) peers.
			peer := common.NextPeer(l.Peers)
			if peer == "" {
				continue
			}
			to := common.MustResolve(peer)
			if to == nil {
				continue
			}

			membership, _ := l.St.Snapshot()
			withoutTS := l.St.ConvertToWithoutTimestamps(membership)

			nonce := rand.Uint64()
			ping := wire.Message{
				Type:  wire.MsgPing,
				Nonce: nonce,
				List:  withoutTS,
			}
			if b, err := wire.EncodeMessage(ping); err == nil {
				_ = l.Net.WriteTo(b, to)
				l.inflight.Add(nonce, l.AckTimeout)
			}

			// case <-reap.C:
			// 	// Reap expired nonces (if you enabled the ticker above).
			// 	now := time.Now()
			// 	for _, n := range l.inflight.Expired(now) {
			// 		// mark suspect / take action
			// 	}
		}
	}
}

func (l *Loop) shouldDrop() bool {
	return l.DropRateRecv > 0 && rand.Float64() < l.DropRateRecv
}
