package wire

import (
	"dgm-g33/pkg/config"
	"dgm-g33/pkg/store"
	"encoding/json"
)

type MsgType uint8

const (
	MsgGossip MsgType = 1
	MsgPing   MsgType = 2
	MsgAck    MsgType = 3
)

type Message struct {
	Type  MsgType                             `json:"type"`
	Nonce uint64                              `json:"nonce,omitempty"`
	List  []store.MemberEntryWithoutTimestamp `json:"list"`
	Cfg   *config.ConfigDTO                   `json:"cfg,omitempty"`
}

type JoinRequest struct {
	List []store.MemberEntryWithoutTimestamp `json:"list"`
}

type JoinResponse struct {
	ConfigDTO config.ConfigDTO                    `json:"config"`
	List      []store.MemberEntryWithoutTimestamp `json:"list"`
}

func EncodeMessage(m Message) ([]byte, error) {
	return json.Marshal(m)
}

func DecodeMessage(b []byte) (Message, error) {
	var m Message
	err := json.Unmarshal(b, &m)
	return m, err
}
