// pkg/protocol/gossip/loop.go
package gossip

import (
	"dgm-g33/pkg/protocol/common"
	"dgm-g33/pkg/store"
	"dgm-g33/pkg/transport"
	"dgm-g33/pkg/wire"
	"math/rand"
	"net"
	"time"
)

type Loop struct {
	St           *store.Store
	Net          *transport.UDP
	Peers        []string      // "ip:port"
	Fanout       int           // k peers per tick
	Period       time.Duration // heartbeat interval
	DropRateRecv float64       // optional receiver-side drop
}

func (l *Loop) Run(recvBuf int) {
	go l.recvLoop(recvBuf)
	go l.txLoop()
}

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

		// Gossip should only send MsgGossip, but be liberal in what you accept:
		switch msg.Type {
		case wire.MsgGossip, wire.MsgPing, wire.MsgAck:
			l.St.MergeFullList(msg.List)
			// No ACKs in gossip; if you get a Ping here, you can ignore or reply with MsgGossip.
			_ = from // you could write back a gossip message if you want a “push-pull” step
		}
	}
}

func (l *Loop) txLoop() {
	t := time.NewTicker(l.Period)
	defer t.Stop()
	for range t.C {
		if len(l.Peers) == 0 {
			continue
		}

		// pick up to Fanout distinct peers
		randomPeers := common.KDistinct(l.Peers, l.Fanout)

		membershipList, _ := l.St.Snapshot()
		// build once per tick
		msg := wire.Message{
			Type: wire.MsgGossip,
			// Nonce unused; leave 0
			List: membershipList,
		}
		b, _ := wire.EncodeMessage(msg)

		for i := 0; i < l.Fanout; i++ {
			to, err := net.ResolveUDPAddr("udp", randomPeers[i])
			if err != nil {
				continue
			}
			_ = l.Net.WriteTo(b, to)
		}
	}
}

func (l *Loop) shouldDrop() bool {
	return l.DropRateRecv > 0 && rand.Float64() < l.DropRateRecv
}
