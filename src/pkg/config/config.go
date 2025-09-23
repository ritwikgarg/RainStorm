package config

import (
	"errors"
	"flag"
	"fmt"
	"log"
	"net"
	"strconv"
	"strings"
	"time"
)

type Mode string

const (
	ModePingAck Mode = "pingack"
	ModeGossip  Mode = "gossip"
)

// Full, node-local config (bootstrap + cluster knobs).
type Config struct {
	// Cluster-wide (propagated)
	Version      int           `json:"version"`
	Mode         Mode          `json:"mode"`
	PingEvery    time.Duration `json:"ping_every"`
	AckTimeout   time.Duration `json:"ack_timeout"`
	PingFanout   int           `json:"ping_fanout"`
	GossipPeriod time.Duration `json:"gossip_period"`
	GossipFanout int           `json:"gossip_fanout"`
	TSuspect     time.Duration `json:"t_suspect"`
	TFail        time.Duration `json:"t_fail"`
	TCleanup     time.Duration `json:"t_cleanup"`
	DropRateRecv float64       `json:"drop_rate_recv"`

	// Local bootstrap (not propagated)
	SelfAddr           string `json:"self_addr"`                      // UDP "ip:port"
	BindAddr           string `json:"bind_addr"`                      // UDP bind "ip:port"
	IntroducerBindAddr string `json:"introducer_bind_addr,omitempty"` // introducer bind addr (optional, for NAT)
	Introducer         string `json:"introducer"`                     // UDP introducer (optional)
	IsIntroducer       bool   `json:"is_introducer"`                  // true if this node is the first
	AdminHTTP          string `json:"admin_http"`                     // ":8080" or "ip:port"
}

// Network-facing DTO. Only the cluster knobs go over the wire.
// Pointers let us detect "field not present" vs "present with zero value".
type ConfigDTO struct {
	Version      *int     `json:"version,omitempty"`
	Mode         *string  `json:"mode,omitempty"`
	PingEvery    *string  `json:"ping_every,omitempty"`
	AckTimeout   *string  `json:"ack_timeout,omitempty"`
	PingFanout   *int     `json:"ping_fanout,omitempty"`
	GossipPeriod *string  `json:"gossip_period,omitempty"`
	GossipFanout *int     `json:"gossip_fanout,omitempty"`
	TSuspect     *string  `json:"t_suspect,omitempty"`
	TFail        *string  `json:"t_fail,omitempty"`
	TCleanup     *string  `json:"t_cleanup,omitempty"`
	DropRateRecv *float64 `json:"drop_rate_recv,omitempty"`
}

func Defaults() Config {
	return Config{
		// propagated
		Version:      1,
		Mode:         ModeGossip,
		PingEvery:    500 * time.Millisecond,
		AckTimeout:   250 * time.Millisecond,
		PingFanout:   1,
		GossipPeriod: 12000 * time.Millisecond,
		GossipFanout: 1,
		TSuspect:     10000 * time.Millisecond,
		TFail:        10000 * time.Millisecond,
		TCleanup:     10000 * time.Millisecond,
		DropRateRecv: 0.0,

		// local bootstrap
		SelfAddr:           "127.0.0.1:5000", // TODO: derive this from OS hostname
		BindAddr:           "0.0.0.0:5000",
		IntroducerBindAddr: "0.0.0.0:6000",
		Introducer:         "",
		IsIntroducer:       false,
		AdminHTTP:          ":8080",
	}
}

/* ------------------------- Centralized validation ------------------------- */

// ValidateLocalBootstrap: only local/identity bits.
func ValidateLocalBootstrap(c *Config) error {
	log.Printf("Validating local bootstrap: self=%q bind=%q introducer=%q is-introducer=%v admin=%q\n",
		c.SelfAddr, c.BindAddr, c.Introducer, c.IsIntroducer, c.AdminHTTP)
	// basic addr checks

	if err := validateUDPAddr(c.SelfAddr); err != nil {
		return fmt.Errorf("self addr: %w", err)
	}
	if err := validateUDPAddr(c.BindAddr); err != nil {
		return fmt.Errorf("bind addr: %w", err)
	}
	// exactly one of Introducer or IsIntroducer
	if (c.Introducer == "" && !c.IsIntroducer) || (c.Introducer != "" && c.IsIntroducer) {
		return errors.New("must specify either introducer OR is-introducer")
	}
	if c.Introducer != "" {
		if err := validateUDPAddr(c.Introducer); err != nil {
			return fmt.Errorf("introducer: %w", err)
		}
	}
	if err := validateAdminAddr(c.AdminHTTP); err != nil {
		return fmt.Errorf("admin http: %w", err)
	}
	return nil
}

// ValidateClusterParams normalizes/validates cluster-wide knobs (one place).
func ValidateClusterParams(c *Config) error {
	// Mode
	if c.Mode != ModePingAck && c.Mode != ModeGossip {
		return errors.New("invalid mode")
	}
	// Periods & counts
	if c.PingEvery <= 0 {
		return errors.New("ping_every must be > 0")
	}
	if c.AckTimeout <= 0 {
		return errors.New("ack_timeout must be > 0")
	}
	if c.PingFanout <= 0 {
		return errors.New("ping_fanout must be > 0")
	}
	if c.GossipPeriod <= 0 {
		return errors.New("gossip_period must be > 0")
	}
	if c.GossipFanout <= 0 {
		return errors.New("gossip_fanout must be > 0")
	}
	// Timers monotonic
	if c.TSuspect <= 0 {
		return errors.New("t_suspect must be > 0")
	}
	if c.TFail <= 0 {
		return errors.New("t_fail must be > 0")
	}
	if c.TCleanup <= 0 {
		return errors.New("t_cleanup must be > 0")
	}
	// Normalize monotonic thresholds
	if c.TFail < c.TSuspect {
		c.TFail = c.TSuspect
	}
	if c.TCleanup < c.TFail {
		c.TCleanup = c.TFail
	}
	// Drop rate clamp
	if c.DropRateRecv < 0 || c.DropRateRecv > 1 {
		return errors.New("drop_rate_recv must be in [0,1]")
	}
	return nil
}

/* ------------------------ Flags (call once at boot) ----------------------- */

func LoadFromFlags() (Config, error) {
	def := Defaults()

	// bootstrap flags
	flag.StringVar(&def.BindAddr, "bind", def.BindAddr, "bind UDP addr (ip:port)")
	flag.StringVar(&def.SelfAddr, "self", def.SelfAddr, "self advertised UDP addr (ip:port)")
	flag.StringVar(&def.Introducer, "introducer", def.Introducer, "introducer UDP addr (optional)")
	flag.BoolVar(&def.IsIntroducer, "is-introducer", def.IsIntroducer, "this node is the introducer")
	flag.StringVar(&def.AdminHTTP, "admin", def.AdminHTTP, "admin http addr (:port or ip:port)")

	// cluster knobs (introducer or CLI changes)
	mode := flag.String("mode", string(def.Mode), "protocol mode: pingack|gossip")
	flag.DurationVar(&def.PingEvery, "ping-every", def.PingEvery, "ping period")
	flag.DurationVar(&def.AckTimeout, "ack-timeout", def.AckTimeout, "ack timeout")
	flag.IntVar(&def.PingFanout, "ping-fanout", def.PingFanout, "ping fanout")
	flag.DurationVar(&def.GossipPeriod, "gossip-period", def.GossipPeriod, "gossip period")
	flag.IntVar(&def.GossipFanout, "gossip-fanout", def.GossipFanout, "gossip fanout")
	flag.DurationVar(&def.TSuspect, "t-sus", def.TSuspect, "suspect after no alive for this")
	flag.DurationVar(&def.TFail, "t-fail", def.TFail, "fail after suspect/no updates")
	flag.DurationVar(&def.TCleanup, "t-cleanup", def.TCleanup, "delete after failed/left")
	flag.Float64Var(&def.DropRateRecv, "drop-recv", def.DropRateRecv, "receiver drop rate [0..1]")

	flag.Parse()

	// apply selected mode
	switch Mode(*mode) {
	case ModePingAck, ModeGossip:
		def.Mode = Mode(*mode)
	default:
		return Config{}, errors.New("invalid mode")
	}

	// centralized checks
	if err := ValidateLocalBootstrap(&def); err != nil {
		return Config{}, err
	}
	if err := ValidateClusterParams(&def); err != nil {
		return Config{}, err
	}
	return def, nil
}

/* -------------------- Config <-> DTO conversions/merge ------------------- */

// ToDTO builds a DTO with ALL cluster knobs (good default for gossip/forward).
func (c Config) ToDTO() ConfigDTO {
	return ConfigDTO{
		Version:      ptrInt(c.Version),
		Mode:         ptrStr(string(c.Mode)),
		PingEvery:    ptrStr(c.PingEvery.String()),
		AckTimeout:   ptrStr(c.AckTimeout.String()),
		PingFanout:   ptrInt(c.PingFanout),
		GossipPeriod: ptrStr(c.GossipPeriod.String()),
		GossipFanout: ptrInt(c.GossipFanout),
		TSuspect:     ptrStr(c.TSuspect.String()),
		TFail:        ptrStr(c.TFail.String()),
		TCleanup:     ptrStr(c.TCleanup.String()),
		DropRateRecv: ptrF64(c.DropRateRecv),
	}
}

// ApplyDTO merges the provided DTO into c (in-place) with version checks.
// Returns (changed, error). If dto.Version is present, only apply if newer.
func (c *Config) ApplyDTO(dto ConfigDTO) (bool, error) {
	next := *c
	changed := false

	// Version handling (optional in DTO, but recommended)
	if dto.Version != nil {
		if *dto.Version <= c.Version {
			// ignore stale or equal; no error (idempotent)
			return false, nil
		}
		next.Version = *dto.Version
		changed = true
	}

	// Mode
	if dto.Mode != nil {
		m := Mode(*dto.Mode)
		if m != ModePingAck && m != ModeGossip {
			return false, errors.New("invalid mode")
		}
		if next.Mode != m {
			next.Mode = m
			changed = true
		}
	}

	// Durations
	var err error
	if dto.PingEvery != nil {
		if next.PingEvery, err = time.ParseDuration(*dto.PingEvery); err != nil || next.PingEvery <= 0 {
			return false, errors.New("invalid ping_every")
		}
		changed = true
	}
	if dto.AckTimeout != nil {
		if next.AckTimeout, err = time.ParseDuration(*dto.AckTimeout); err != nil || next.AckTimeout <= 0 {
			return false, errors.New("invalid ack_timeout")
		}
		changed = true
	}
	if dto.GossipPeriod != nil {
		if next.GossipPeriod, err = time.ParseDuration(*dto.GossipPeriod); err != nil || next.GossipPeriod <= 0 {
			return false, errors.New("invalid gossip_period")
		}
		changed = true
	}
	if dto.TSuspect != nil {
		if next.TSuspect, err = time.ParseDuration(*dto.TSuspect); err != nil || next.TSuspect <= 0 {
			return false, errors.New("invalid t_suspect")
		}
		changed = true
	}
	if dto.TFail != nil {
		if next.TFail, err = time.ParseDuration(*dto.TFail); err != nil || next.TFail <= 0 {
			return false, errors.New("invalid t_fail")
		}
		changed = true
	}
	if dto.TCleanup != nil {
		if next.TCleanup, err = time.ParseDuration(*dto.TCleanup); err != nil || next.TCleanup <= 0 {
			return false, errors.New("invalid t_cleanup")
		}
		changed = true
	}

	// Int knobs
	if dto.PingFanout != nil {
		if *dto.PingFanout <= 0 {
			return false, errors.New("ping_fanout must be > 0")
		}
		if next.PingFanout != *dto.PingFanout {
			next.PingFanout = *dto.PingFanout
			changed = true
		}
	}
	if dto.GossipFanout != nil {
		if *dto.GossipFanout <= 0 {
			return false, errors.New("gossip_fanout must be > 0")
		}
		if next.GossipFanout != *dto.GossipFanout {
			next.GossipFanout = *dto.GossipFanout
			changed = true
		}
	}

	// Float knobs
	if dto.DropRateRecv != nil {
		if *dto.DropRateRecv < 0 || *dto.DropRateRecv > 1 {
			return false, errors.New("drop_rate_recv must be in [0,1]")
		}
		if next.DropRateRecv != *dto.DropRateRecv {
			next.DropRateRecv = *dto.DropRateRecv
			changed = true
		}
	}

	// Centralized normalization/validation for cluster knobs
	if err := ValidateClusterParams(&next); err != nil {
		return false, err
	}

	// Commit
	if changed {
		*c = next
	}
	return changed, nil
}

/* ------------------------------ helpers ---------------------------------- */

func ptrStr(s string) *string   { return &s }
func ptrInt(i int) *int         { return &i }
func ptrF64(f float64) *float64 { return &f }

func validateUDPAddr(addr string) error {
	if addr == "" {
		return errors.New("empty")
	}
	if _, err := net.ResolveUDPAddr("udp", addr); err != nil {
		return err
	}
	return nil
}

// Accepts ":port" or "ip:port".
func validateAdminAddr(addr string) error {
	if addr == "" {
		return errors.New("empty")
	}
	if strings.HasPrefix(addr, ":") {
		p := strings.TrimPrefix(addr, ":")
		if _, err := strconv.Atoi(p); err != nil || p == "" {
			return errors.New("bad port")
		}
		return nil
	}
	_, err := net.ResolveTCPAddr("tcp", addr)
	return err
}

// ApplyRemote applies a DTO that must come from the network.
// Requires dto.Version and only accepts strictly newer versions (handled by ApplyDTO).
func (c *Config) ApplyRemote(dto ConfigDTO) (bool, error) {
	if dto.Version == nil {
		return false, errors.New("remote config missing version")
	}
	return c.ApplyDTO(dto)
}

// BumpAndApplyLocal applies a DTO from local CLI/admin.
// Ensures the version is bumped locally (current+1) if not provided/higher.
func (c *Config) BumpAndApplyLocal(dto ConfigDTO) (bool, error) {
	next := c.Version + 1
	if dto.Version == nil || *dto.Version <= c.Version {
		dto.Version = &next
	}
	return c.ApplyDTO(dto)
}
