package config

import (
	"encoding/json"
	"errors"
	"flag"
	"os"
	"time"
)

type Mode string

const (
	ModePingAck Mode = "pingack"
	ModeGossip  Mode = "gossip"
)

// Identity / networking
type Config struct {
	SelfAddr   string   `json:"self_addr"`  // "ip:port" we advertise
	BindAddr   string   `json:"bind_addr"`  // "ip:port" we bind UDP on
	Peers      []string `json:"peers"`      // peer addresses ("ip:port")
	Introducer string   `json:"introducer"` // TODO: Enforce either is-introducer or introducer flag

	// Protocol
	Mode Mode `json:"mode"` // pingack | gossip

	// Ping/Ack knobs
	PingEvery  time.Duration `json:"ping_every"`
	AckTimeout time.Duration `json:"ack_timeout"`
	//TODO: add PingFanout

	// Gossip knobs
	GossipPeriod time.Duration `json:"gossip_period"`
	GossipFanout int           `json:"gossip_fanout"`

	// Detection timers
	TSuspect time.Duration `json:"t_suspect"` // TODO: Figure out what should be datatype fo timers (int or string or time.Duration)
	TFail    time.Duration `json:"t_fail"`
	TCleanup time.Duration `json:"t_cleanup"`

	// Testing
	DropRateRecv float64 `json:"drop_rate_recv"`

	// Admin
	AdminHTTP string `json:"admin_http"` // ":8080"
}

func Defaults() Config {
	return Config{
		SelfAddr:     "127.0.0.1:5000", // TODO: SelfAddr must be Domain name of current machine (Check if it is able to map its own Domain Name to IP)
		BindAddr:     "0.0.0.0:5000",
		Peers:        nil, // TODO: Peers must be Domain name of all 9 VM's except itself
		Mode:         ModePingAck,
		PingEvery:    500 * time.Millisecond,
		AckTimeout:   250 * time.Millisecond,
		GossipPeriod: 500 * time.Millisecond,
		GossipFanout: 3,
		TSuspect:     3 * time.Second,
		TFail:        5 * time.Second,
		TCleanup:     60 * time.Second,
		DropRateRecv: 0.0, // [0..1]
		AdminHTTP:    ":8080",
	}
}

func LoadFromFlags() (Config, error) {
	def := Defaults()

	var cfgPath string
	flag.StringVar(&cfgPath, "config", "", "path to JSON config file")
	flag.StringVar(&def.BindAddr, "bind", def.BindAddr, "bind UDP addr (ip:port)")
	flag.StringVar(&def.SelfAddr, "self", def.SelfAddr, "self advertised addr (ip:port)")
	flag.StringVar(&def.AdminHTTP, "admin", def.AdminHTTP, "admin http addr (:port)")
	mode := flag.String("mode", string(def.Mode), "protocol mode: pingack|gossip")
	flag.DurationVar(&def.PingEvery, "ping-every", def.PingEvery, "ping period")
	flag.DurationVar(&def.AckTimeout, "ack-timeout", def.AckTimeout, "ack timeout")
	flag.DurationVar(&def.GossipPeriod, "gossip-period", def.GossipPeriod, "gossip period")
	flag.IntVar(&def.GossipFanout, "gossip-fanout", def.GossipFanout, "gossip fanout")
	flag.DurationVar(&def.TSuspect, "t-sus", def.TSuspect, "suspect after no alive for this")
	flag.DurationVar(&def.TFail, "t-fail", def.TFail, "fail after suspect/no updates")
	flag.DurationVar(&def.TCleanup, "t-cleanup", def.TCleanup, "delete after failed/left")
	flag.Float64Var(&def.DropRateRecv, "drop-recv", def.DropRateRecv, "receiver drop rate [0..1]")
	// TODO: Add PingFanout, Introducer, Is-Introducer
	flag.Parse()

	if cfgPath != "" {
		b, err := os.ReadFile(cfgPath)
		if err != nil {
			return Config{}, err
		}
		if err := json.Unmarshal(b, &def); err != nil {
			return Config{}, err
		}
	}

	switch Mode(*mode) {
	case ModePingAck, ModeGossip:
		def.Mode = Mode(*mode)
	default:
		return Config{}, errors.New("invalid mode")
	}

	// Remaining CLI args treated as peers
	def.Peers = append(def.Peers, flag.Args()...)

	return def, nil
}

func Save(path string, c Config) error {
	b, err := json.MarshalIndent(c, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(path, b, 0644)
}
