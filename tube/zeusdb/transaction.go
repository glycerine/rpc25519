// Package zeusdb provides strictly serializable transactions over Tube members.
package zeusdb

import (
	"bytes"
	"errors"
	"fmt"
	"math"
	"math/big"
	"slices"
	"time"

	"github.com/glycerine/rpc25519/tube"
	"github.com/glycerine/yogadb"
)

// Value is a ZeusDB record. A nil *Value means the key is absent. Put and
// Add take an optional caller Hlc and store the transaction owner's later Hlc.
type Value struct {
	Key  string
	Val  []byte
	Hlc  tube.HLC
	Vtyp uint64
}
type Kind uint8

const (
	Get Kind = iota
	Put
	Delete
	// Check compares bytes and type. A nil argument expects absence.
	Check
	// Add adds an unsigned big-endian magnitude and stores the supplied Vtyp.
	Add
)

type Op struct {
	Kind  Kind
	Key   string
	Value *Value
}
type Transaction []Op

// MaxCallerHLCLead bounds how far ahead of this node's physical clock a
// caller-supplied write timestamp may be. The owner's clock advances past
// every accepted timestamp and never comes back, at every member and across
// view changes, so an unbounded value could use up the clock for good.
const MaxCallerHLCLead = 30 * 24 * time.Hour

// Result contains the previous value for each executed operation, in order.
// A failed Check includes its actual value and rolls back the entire program.
type Result struct {
	Applied bool
	Before  []*Value
}

func copyValue(v *Value) *Value {
	if v == nil {
		return nil
	}
	out := *v
	out.Val = bytes.Clone(v.Val)
	return &out
}
func matchesPayload(a, b *Value) bool {
	if a == nil || b == nil {
		return a == b
	}
	return a.Vtyp == b.Vtyp && bytes.Equal(a.Val, b.Val)
}
func (tx Transaction) prepare() (program Transaction, keys []string, readOnly bool, err error) {
	if len(tx) == 0 {
		return nil, nil, false, errors.New("empty transaction")
	}
	readOnly = true
	for _, op := range tx {
		if op.Kind > Add || len(op.Key) > yogadb.MaxKeySize-1 || (op.Kind == Put || op.Kind == Add) && op.Value == nil || (op.Kind == Get || op.Kind == Delete) && op.Value != nil {
			return nil, nil, false, errors.New("invalid ZeusDB operation")
		}
		if op.Kind == Put || op.Kind == Add {
			if op.Value.Key != "" && op.Value.Key != op.Key {
				return nil, nil, false, fmt.Errorf("record key %q differs from operation key %q", op.Value.Key, op.Key)
			}
			if op.Value.Hlc == math.MaxInt64 {
				return nil, nil, false, errors.New("caller HLC has no successor")
			}
			if op.Value.Hlc > tube.PhysicalTime48()+tube.HLC(MaxCallerHLCLead) {
				return nil, nil, false, fmt.Errorf("caller HLC is more than %v ahead of this node's clock", MaxCallerHLCLead)
			}
		}
		op.Value = copyValue(op.Value)
		program = append(program, op)
		keys = append(keys, op.Key)
		if op.Kind != Get && op.Kind != Check {
			readOnly = false
		}
	}
	slices.Sort(keys)
	return program, slices.Compact(keys), readOnly, nil
}

// The owner assigns one version to all the records written by an atomic
// transaction. A comparison operand never contributes a clock observation.
func (tx Transaction) writeVersion(clock tube.HLC) (tube.HLC, error) {
	var observed tube.HLC
	writesValue := false
	for _, op := range tx {
		if op.Kind == Put || op.Kind == Add {
			observed = max(observed, op.Value.Hlc)
			writesValue = true
		}
	}
	if !writesValue {
		return 0, nil
	}
	if clock == math.MaxInt64 {
		return 0, errors.New("ZeusDB write clock exhausted")
	}
	return clock.ReceiveMessageWithHLC(observed), nil
}

func evaluate(tx Transaction, keys []string, store map[string]*Value, version tube.HLC) (Result, map[string]*Value) {
	patch := make(map[string]*Value, len(keys))
	for _, k := range keys {
		patch[k] = store[k]
	}
	res := Result{Applied: true}
	for _, op := range tx {
		old := patch[op.Key]
		res.Before = append(res.Before, copyValue(old))
		switch op.Kind {
		case Put:
			patch[op.Key] = &Value{Key: op.Key, Val: op.Value.Val, Hlc: version, Vtyp: op.Value.Vtyp}
		case Delete:
			patch[op.Key] = nil
		case Check:
			if !matchesPayload(old, op.Value) {
				res.Applied = false
				for _, k := range keys {
					patch[k] = store[k]
				}
				return res, patch
			}
		case Add:
			var sum, delta big.Int
			if old != nil {
				sum.SetBytes(old.Val)
			}
			delta.SetBytes(op.Value.Val)
			patch[op.Key] = &Value{Key: op.Key, Val: sum.Add(&sum, &delta).Bytes(), Hlc: version, Vtyp: op.Value.Vtyp}
		}
	}
	return res, patch
}
