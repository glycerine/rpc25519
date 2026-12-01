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

// Report is what one replica holds when a view change reaches it. Once it
// has observed the new view it accepts nothing more in the old one, so a
// report stays true until the replica installs the new view.
type Report struct {
	// Installed says the replica has installed the new view already, and
	// Plan is the plan it installed.
	Installed bool `zid:"0"`
	Plan      Plan `zid:"1"`

	// Held says the replica's store has installed a view, and Header which.
	// A store that is not held is empty.
	Held   bool                `zid:"2"`
	Header tube.RMVersionTuple `zid:"3"`
	// Exact says the replica ran the Header view in this process and so
	// knows which of its keys it has not seen validated. A process that
	// restarted on its predecessor's store does not. Pending holds the
	// accepted states of those keys.
	Exact   bool                 `zid:"4"`
	Pending map[string]*KeyState `zid:"5"`
	// Wanted holds the replica's accepted states for the keys the asker
	// named, and Absent the named keys it holds nothing for.
	Wanted map[string]*KeyState `zid:"6"`
	Absent []string             `zid:"7"`
	Clock  tube.HLC             `zid:"8"`
}

// Plan says how the members of a new view arrive at the one image it starts
// from. It is a function of their reports, so every member computes the same
// one.
type Plan struct {
	// Genesis: no member holds anything and the tablespace's founder is
	// among them. The image is empty.
	Genesis bool `zid:"0"`
	// Base is the newest view installed by a replica that the membership
	// service vouches for as current. The image is the accepted state of one
	// store at Base, the Donor.
	Base  tube.RMVersionTuple `zid:"1"`
	Donor string              `zid:"2"`
	// Exact says the donor knew which of its keys were unvalidated, and Patch
	// holds its accepted states for them. Every other key of the donor is
	// validated, and so is held, in the same state, by every store at Base
	// that has that key validated too.
	Exact bool                 `zid:"3"`
	Patch map[string]*KeyState `zid:"4"`
	Clock tube.HLC             `zid:"5"`
}

// ReportRequest asks what a replica holds for the change to View, and for
// its accepted states of Keys.
type ReportRequest struct {
	View tube.RMVersionTuple `zid:"0"`
	Keys []string            `zid:"1"`
}

// ImageRequest asks for the key states after key After, or from the start.
type ImageRequest struct {
	View   tube.RMVersionTuple `zid:"0"`
	After  string              `zid:"1"`
	Resume bool                `zid:"2"`
}

type ImageRow struct {
	Key   string    `zid:"0"`
	State *KeyState `zid:"1"`
}

type ImagePage struct {
	Rows []ImageRow `zid:"0"`
	More bool       `zid:"1"`
}

// SyncRequest asks a replica to push the store directory of View, which it
// has installed, into Dir on the asker's node.
type SyncRequest struct {
	View tube.RMVersionTuple `zid:"0"`
	Dir  string              `zid:"1"`
}

type SyncReply struct {
	Sent int64 `zid:"0"`
}
