package daemon

import (
	"dgm-g33/pkg/config"
	nodeid "dgm-g33/pkg/node"
	"dgm-g33/pkg/protocol/gossip"
	"dgm-g33/pkg/protocol/pingack"
	"dgm-g33/pkg/store"
	"dgm-g33/pkg/suspicion"
	"dgm-g33/pkg/transport"
	"encoding/json"
	"log"
	"net/http"
	"net/netip"
	"strings"
	"sync/atomic"
	"time"
)

type Daemon struct {
	st  *store.Store
	net *transport.UDP

	mode   atomic.Value // holds config.Mode
	loopPA *pingack.Loop
	loopGo *gossip.Loop
	sm     *suspicion.Manager

	cfg config.Config
}

func Run(cfg config.Config) (*Daemon, error) {
	ap, err := netip.ParseAddrPort(strings.TrimSpace(cfg.SelfAddr))
	if err != nil {
		// handle invalid "ip:port"
		panic(err) // or return an error
	}

	endpoint := &nodeid.Endpoint{
		IP:   ap.Addr(), // netip.Addr
		Port: ap.Port(), // uint16
	}

	selfNodeID := nodeid.New(*endpoint)

	// NOTE: if you use nodeid.NodeID, create it and pass that to store.New(...) instead of a string.
	st := store.New(selfNodeID)

	// UDP
	udp, err := transport.Listen(cfg.BindAddr)
	if err != nil {
		return nil, err
	}

	d := &Daemon{st: st, net: udp, cfg: cfg}
	d.mode.Store(cfg.Mode)

	// Suspicion manager runs regardless of protocol
	d.sm = &suspicion.Manager{
		St:       st,
		TSuspect: cfg.TSuspect,
		TFail:    cfg.TFail,
		TCleanup: cfg.TCleanup,
	}
	go d.sm.Run()

	// Start the selected protocol
	d.startProtocol(cfg)

	// Admin HTTP for runtime tweaks (also running on a separate goroutine)
	go d.adminHTTP(cfg.AdminHTTP)

	return d, nil
}

func (d *Daemon) startProtocol(cfg config.Config) {
	switch cfg.Mode {
	case config.ModePingAck:
		d.stopGossip()
		d.loopPA = pingack.New(d.st, d.net, cfg.Peers, cfg.PingEvery, cfg.AckTimeout) // TODO: add PingFanout
		d.loopPA.DropRateRecv = cfg.DropRateRecv
		d.loopPA.Run(64 << 10) // 64KB recv buffer
	case config.ModeGossip:
		d.stopPingAck()
		d.loopGo = gossip.New(d.st, d.net, cfg.Peers, cfg.GossipPeriod, cfg.GossipFanout)
		d.loopGo.DropRateRecv = cfg.DropRateRecv
		d.loopGo.Run(64 << 10)
	}
}

func (d *Daemon) stopPingAck() {
	if d.loopPA != nil {
		d.loopPA.Close()
		d.loopPA = nil
	}
}
func (d *Daemon) stopGossip() {
	if d.loopGo != nil {
		d.loopGo.Close()
		d.loopGo = nil
	}
}

func (d *Daemon) adminHTTP(addr string) {
	type setReq struct {
		Mode         *config.Mode   `json:"mode,omitempty"`
		DropRateRecv *float64       `json:"drop_rate_recv,omitempty"`
		PingEvery    *time.Duration `json:"ping_every,omitempty"`
		GossipPeriod *time.Duration `json:"gossip_period,omitempty"`
		GossipFanout *int           `json:"gossip_fanout,omitempty"`
		// TODO: Add PingFanout, TSuspect, TFail, TCleanup
	}

	http.HandleFunc("/get", func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(d.cfg)
	})

	http.HandleFunc("/set", func(w http.ResponseWriter, r *http.Request) {
		var req setReq
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, err.Error(), 400)
			return
		}
		// Apply live changes
		if req.DropRateRecv != nil {
			d.cfg.DropRateRecv = *req.DropRateRecv
			if d.loopPA != nil {
				d.loopPA.DropRateRecv = *req.DropRateRecv
			}
			if d.loopGo != nil {
				d.loopGo.DropRateRecv = *req.DropRateRecv
			}
		}
		if req.PingEvery != nil {
			d.cfg.PingEvery = *req.PingEvery
			if d.loopPA != nil {
				d.loopPA.PingEvery = *req.PingEvery
			}
		}
		if req.GossipPeriod != nil {
			d.cfg.GossipPeriod = *req.GossipPeriod
			if d.loopGo != nil {
				d.loopGo.Period = *req.GossipPeriod
			}
		}
		if req.GossipFanout != nil {
			d.cfg.GossipFanout = *req.GossipFanout
			if d.loopGo != nil {
				d.loopGo.Fanout = *req.GossipFanout
			}
		}
		if req.Mode != nil && *req.Mode != d.cfg.Mode {
			d.cfg.Mode = *req.Mode
			d.startProtocol(d.cfg) // will stop the other driver and start the new one
			d.mode.Store(d.cfg.Mode)
		}
		_ = json.NewEncoder(w).Encode(d.cfg)
	})

	log.Printf("admin http listening on %s", addr)
	_ = http.ListenAndServe(addr, nil)
}

func (d *Daemon) Close() {
	d.stopPingAck()
	d.stopGossip()
	if d.sm != nil {
		d.sm.Close()
	}
	if d.net != nil {
		_ = d.net.Close()
	}
}
