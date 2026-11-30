package hermes

import "github.com/glycerine/rpc25519/tube"

//go:generate greenpack -file wire.go -io=false -gstring=false -tests=false

type Kind uint8

const (
	Read Kind = iota
	Put
	CAS
	// FetchAdd interprets byte strings as unsigned big-endian magnitudes.
	FetchAdd
	// CAShlc compares Vtyp, Value bytes, and the exact expected Hlc.
	CAShlc
)

// Value is a stored record. A nil *Value denotes absence, including in CAS.
type Value struct {
	Key   string   `zid:"0"`
	Value []byte   `zid:"1"`
	Hlc   tube.HLC `zid:"2"`
	Vtyp  uint64   `zid:"3"`
}

type Request struct {
	Key    string `zid:"0"`
	ID     uint64 `zid:"1"`
	Kind   Kind   `zid:"2"`
	Expect *Value `zid:"3"` // Nil expects absence for both CAS operations.
	Write  *Value `zid:"4"`
}

// PeerRequest pins a forwarded update to one observed revision.
type PeerRequest struct {
	Command  Request `zid:"0"`
	Revision *uint64 `zid:"1"`
}

type Result struct {
	Before  *Value `zid:"0"`
	Swapped bool   `zid:"1"`
}

// KeyState is the materialized payload of an accepted Hermes proposal.
// Clock retains the assigned HLC even when the key has been deleted.
type KeyState struct {
	Value    *Value   `zid:"0"`
	Clock    tube.HLC `zid:"1"`
	Revision uint64   `zid:"2"`
	ID       uint64   `zid:"3"`
	Reply    Result   `zid:"4"`
}

// LogEntry decodes the command records in older databases and checkpoints.
type LogEntry struct {
	Request Request  `zid:"0"`
	Hlc     tube.HLC `zid:"1"` // Zero for a failed CAS or a legacy entry predating write versions.
}

type Tag struct {
	Round  uint64 `zid:"0"`
	Origin string `zid:"1"`
}

type MessageKind uint8

const (
	Invalidate MessageKind = iota
	Acknowledge
	Validate
)

type Message struct {
	View  tube.RMVersionTuple `zid:"0"`
	From  string              `zid:"1"`
	To    string              `zid:"2"`
	Key   string              `zid:"3"`
	Kind  MessageKind         `zid:"4"`
	Tag   Tag                 `zid:"5"`
	State *KeyState           `zid:"6"`
}

// SnapshotReply distinguishes an uninstalled shadow from an empty sealed donor.
type SnapshotReply struct {
	Available   bool                 `zid:"0"`
	Uninstalled bool                 `zid:"1"`
	Keys        map[string]*KeyState `zid:"2"`
}

// LegacySnapshotReply is read only for handoff from a pre-compaction donor.
type LegacySnapshotReply struct {
	Available   bool                  `zid:"0"`
	Uninstalled bool                  `zid:"1"`
	Keys        map[string][]LogEntry `zid:"2"`
}
