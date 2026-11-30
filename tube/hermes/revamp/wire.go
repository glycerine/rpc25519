package revamp

import "github.com/glycerine/rpc25519/tube"

//go:generate greenpack -file wire.go -io=false -gstring=false -tests=false

type Kind uint8

const (
	Read Kind = iota
	Put
	CAS
	// FetchAdd interprets byte strings as unsigned big-endian magnitudes.
	FetchAdd
)

// Value distinguishes absence from a present, possibly empty byte string.
type Value struct {
	Present bool   `zid:"0"`
	Data    string `zid:"1"`
}

type Request struct {
	Key    string `zid:"0"`
	ID     uint64 `zid:"1"`
	Kind   Kind   `zid:"2"`
	Expect Value  `zid:"3"`
	Write  Value  `zid:"4"`
}

type Result struct {
	Before  Value `zid:"0"`
	Swapped bool  `zid:"1"`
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

// Log is in execution order. Every published slice is immutable.
type Message struct {
	View tube.RMVersionTuple `zid:"0"`
	From string              `zid:"1"`
	To   string              `zid:"2"`
	Key  string              `zid:"3"`
	Kind MessageKind         `zid:"4"`
	Tag  Tag                 `zid:"5"`
	Log  []Request           `zid:"6"`
}

// SnapshotReply distinguishes an uninstalled shadow from an empty sealed donor.
type SnapshotReply struct {
	Available   bool                 `zid:"0"`
	Uninstalled bool                 `zid:"1"`
	Keys        map[string][]Request `zid:"2"`
}
