package gossip

import (
	"math/rand"
	"net"
	"time"

	"dgm-g33/pkg/store"
	"dgm-g33/pkg/transport"
	"dgm-g33/pkg/wire"
)

type Loop struct {
	St    *store.Store
	Net   *transport.UDP
	Peers []string

	Fanout int
	Period time.Duration

	DropRateRecv float64

	stop chan struct{}
}

func New(st *store.Store, net *transport.UDP, peers []string, period time.Duration, fanout int) *Loop {
	return &Loop{
		St:     st,
		Net:    net,
		Peers:  peers,
		Fanout: fanout,
		Period: period,
		stop:   make(chan struct{}),
	}
}

func (l *Loop) Run(recvBuf int) {
	// Separate goroutine for recv and send loops
	go l.recvLoop(recvBuf)
	go l.txLoop()
}

func (l *Loop) Close() { close(l.stop) }

func (l *Loop) recvLoop(recvBuf int) {
	buf := make([]byte, recvBuf)
	for {
		select {
		case <-l.stop:
			return
		default:
		}
		n, _, err := l.Net.Read(buf)
		if err != nil {
			return
		}
		if l.DropRateRecv > 0 && rand.Float64() < l.DropRateRecv {
			continue
		}
		msg, err := wire.DecodeMessage(buf[:n])
		withTS := l.St.ConvertFromWithoutTimestamps(msg.List)
		if err != nil {
			continue
		}
		switch msg.Type {
		case wire.MsgGossip, wire.MsgPing, wire.MsgAck:
			l.St.MergeFullList(withTS)
		}
	}
}

func (l *Loop) txLoop() {
	t := time.NewTicker(l.Period)
	defer t.Stop()
	for {
		select {
		case <-l.stop:
			return
		case <-t.C:
		}
		if len(l.Peers) == 0 {
			continue
		}
		perm := rand.Perm(len(l.Peers))
		k := l.Fanout
		if k > len(perm) {
			k = len(perm)
		}

		membershipList, _ := l.St.Snapshot()
		withoutTS := l.St.ConvertToWithoutTimestamps(membershipList)

		msg := wire.Message{Type: wire.MsgGossip, List: withoutTS}
		b, _ := wire.EncodeMessage(msg)
		for i := 0; i < k; i++ {
			to, err := net.ResolveUDPAddr("udp", l.Peers[perm[i]])
			if err != nil {
				continue
			}
			_ = l.Net.WriteTo(b, to)
		}
	}
}
