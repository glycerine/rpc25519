// Package dbclient is the rpc25519 client protocol for the ZeusDB and Hermes REPLs.
package dbclient

import (
	"context"
	"errors"
	"slices"
	"strings"

	"github.com/glycerine/rpc25519/tube"
)

const Zeus = "zeusdb"
const Hermes = "hermes"

type Record struct {
	Key  string
	Val  []byte
	Vtyp uint64
	Hlc  tube.HLC
}

type Op struct {
	Kind, Key     string
	Value, Expect *Record
}

type Scan struct {
	Start, End, Prefix string
	Descending         bool
	KeysOnly           bool
}

func (s Scan) Matches(k string) bool {
	return k >= s.Start && (s.End == "" || k < s.End) && strings.HasPrefix(k, s.Prefix)
}

// ErrScanPending means a matching key is still awaiting validation.
var ErrScanPending = errors.New("scan waiting for a pending write")

type Request struct {
	Ops  []Op
	Scan *Scan
}

func (q Request) Validate(database string) error {
	if q.Scan != nil {
		if len(q.Ops) != 0 {
			return errors.New("a scan must run separately")
		}
		return nil
	}
	if len(q.Ops) == 0 {
		return errors.New("empty program")
	}
	if database == Hermes && len(q.Ops) != 1 {
		return errors.New("Hermes operates on one key per request")
	}
	for _, op := range q.Ops {
		switch op.Kind {
		case "get", "del":
			if op.Value != nil || op.Expect != nil {
				return errors.New("unexpected value")
			}
		case "put", "add":
			if op.Value == nil || op.Expect != nil {
				return errors.New("expected a write value")
			}
		case "check":
			if database != Zeus || op.Value != nil {
				return errors.New("check requires a ZeusDB predicate")
			}
		case "cas", "cashlc":
			if op.Kind == "cashlc" && database != Hermes {
				return errors.New("cashlc requires Hermes")
			}
		default:
			return errors.New("unknown operation " + op.Kind)
		}
	}
	return nil
}

// Item preserves absence inside gob slices, which cannot contain nil elements.
type Item struct{ Record *Record }

type Reply struct {
	Applied bool
	// One previous value per executed operation, or ordered matching records for a scan.
	Values []Item
	Error  string
}

// A rejected predicate returns the observations through the failing operation.
func (r Reply) validate(q Request) error {
	if q.Scan != nil {
		for _, item := range r.Values {
			if item.Record == nil {
				return errors.New("absent record in database scan reply")
			}
		}
	} else if len(r.Values) == 0 || len(r.Values) > len(q.Ops) || r.Applied && len(r.Values) != len(q.Ops) {
		return errors.New("invalid operation count in database reply")
	}
	return nil
}

func (q Request) mutates() bool {
	for _, op := range q.Ops {
		if op.Kind != "get" && op.Kind != "check" {
			return true
		}
	}
	return false
}

type Execute func(context.Context, Request) (Reply, error)

// Order a leased snapshot outside the data loop. Record descriptors belong to
// this response and their payloads are immutable once accepted by the service.
func (s Scan) finish(r *Reply) {
	slices.SortFunc(r.Values, func(a, b Item) int {
		cmp := strings.Compare(a.Record.Key, b.Record.Key)
		if s.Descending {
			return -cmp
		}
		return cmp
	})
	if s.KeysOnly {
		for _, i := range r.Values {
			i.Record.Val = nil
		}
	}
}
