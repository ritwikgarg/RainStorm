// pkg/protocol/gossip/loop.go
package gossip

import (
	"dgm-g33/pkg/config"
	"dgm-g33/pkg/protocol/common"
	"dgm-g33/pkg/store"
	"dgm-g33/pkg/transport"
	"dgm-g33/pkg/wire"
	"log"
	"math/rand"
	"net"
	"sync"
	"sync/atomic"
	"time"
)

type Loop struct {
	mu  sync.RWMutex
	St  *store.Store
	Net *transport.UDP

	// timings
	GossipPeriod time.Duration
	GossipFanout int

	DropRateRecv float64

	stop chan struct{}

	// last config to piggyback + callback to apply inbound configs
	cfgDTO   atomic.Value // stores config.ConfigDTO
	OnConfig func(config.ConfigDTO)
}

func New(st *store.Store, net *transport.UDP, gossipPeriod time.Duration, gossipFanout int) *Loop {
	l := &Loop{
		St:           st,
		Net:          net,
		GossipFanout: gossipFanout,
		GossipPeriod: gossipPeriod,
		stop:         make(chan struct{}),
	}
	// initialize with empty DTO; daemon should set a real one shortly
	l.cfgDTO.Store(config.ConfigDTO{})
	return l
}

// Allow daemon to update the DTO we piggyback
func (l *Loop) SetConfigDTO(dto config.ConfigDTO) { l.cfgDTO.Store(dto) }
func (l *Loop) getConfigDTO() (config.ConfigDTO, bool) {
	v := l.cfgDTO.Load()
	if v == nil {
		return config.ConfigDTO{}, false
	}
	dto, ok := v.(config.ConfigDTO)
	return dto, ok
}

// Run starts recv and send loops.
func (l *Loop) Run(recvBuf int) {
	go l.recvLoop(recvBuf)
	go l.gossipLoop()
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
			log.Println("read error in gossip recv loop:", err)
			return
		}
		if l.shouldDrop() {
			continue
		}

		msg, err := wire.DecodeMessage(buf[:n])
		if err != nil {
			log.Println("decode error in gossip recv loop:", err)
			continue
		}

		// apply incoming config if present
		if msg.Cfg != nil && l.OnConfig != nil {
			l.OnConfig(*msg.Cfg)
		}

		withTS := l.St.ConvertFromWithoutTimestamps(msg.List)
		switch msg.Type {
		case wire.MsgGossip, wire.MsgPing, wire.MsgAck: // accepts ping/ack to handle incoming messages during protocol switch
			l.St.MergeFullList(withTS)
		}
		printTable("received in gossip", l.St)
	}
}

func (l *Loop) gossipLoop() {
	l.mu.RLock()
	ticker := time.NewTicker(l.GossipPeriod)
	l.mu.RUnlock()
	defer ticker.Stop()

	lastPeriod := l.GossipPeriod

	for {
		select {
		case <-l.stop:
			return

		case <-ticker.C:
			// Snapshot config under read lock
			l.mu.RLock()
			period := l.GossipPeriod
			fanout := l.GossipFanout
			//drop := l.DropRateRecv //TODO
			l.mu.RUnlock()

			// Do the gossip work
			membershipList, selfID := l.St.Snapshot()
			printTable("going to gossip", l.St)
			peers := common.ResolvePeersFromMemberList(membershipList, selfID)
			withoutTS := l.St.ConvertToWithoutTimestamps(membershipList)

			if len(peers) > 0 {
				perm := rand.Perm(len(peers))
				k := fanout
				if k > len(perm) {
					k = len(perm)
				}

				msg := wire.Message{Type: wire.MsgGossip, List: withoutTS}
				if dto, ok := l.getConfigDTO(); ok {
					msg.Cfg = &dto
				}

				if b, err := wire.EncodeMessage(msg); err == nil {
					for i := 0; i < k; i++ {
						if to, err := net.ResolveUDPAddr("udp", peers[perm[i]]); err == nil {
							_ = l.Net.WriteTo(b, to)
						}
					}
				}
			}

			// Check if GossipPeriod changed → reset ticker
			if period != lastPeriod {
				ticker.Stop()
				ticker = time.NewTicker(period)
				lastPeriod = period
			}
		}
	}
}

func (l *Loop) shouldDrop() bool {
	return l.DropRateRecv > 0 && rand.Float64() < l.DropRateRecv
}

func (l *Loop) Reconfigure(next config.Config) {
	l.mu.Lock()
	l.GossipPeriod = next.GossipPeriod
	l.GossipFanout = next.GossipFanout
	l.DropRateRecv = next.DropRateRecv
	l.mu.Unlock()
}

func printTable(tag string, st *store.Store) {
	membershipList, _ := st.Snapshot()
	list := membershipList
	log.Printf("\n-----------------------------------------------------------------------")
	log.Printf("\n== %s @ %s ==\n", tag, time.Now().Format("2006-01-02 15:04:05"))
	for _, m := range list {
		log.Printf("  %s  inc=%d  state=%v  at=%s\n",
			m.ID.NodeIDToString(), m.Incarnation, m.State, m.LastUpdate.Format("2006-01-02 15:04:05"))
	}
	if len(list) == 0 {
		log.Println("  (empty)")
	}
	log.Printf("\n-----------------------------------------------------------------------\n")

}
