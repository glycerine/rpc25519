// Package zeusdb provides strictly serializable transactions over Tube members.
package zeusdb

import (
	"bytes"
	"errors"
	"github.com/glycerine/yogadb"
	"math/big"
	"slices"
)

type Value struct {
	Bytes []byte
	Vtyp  uint64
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
	return &Value{bytes.Clone(v.Bytes), v.Vtyp}
}
func equal(a, b *Value) bool {
	if a == nil || b == nil {
		return a == b
	}
	return a.Vtyp == b.Vtyp && bytes.Equal(a.Bytes, b.Bytes)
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
func evaluate(tx Transaction, keys []string, store map[string]*Value) (Result, map[string]*Value) {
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
			patch[op.Key] = op.Value
		case Delete:
			patch[op.Key] = nil
		case Check:
			if !equal(old, op.Value) {
				res.Applied = false
				for _, k := range keys {
					patch[k] = store[k]
				}
				return res, patch
			}
		case Add:
			var sum, delta big.Int
			if old != nil {
				sum.SetBytes(old.Bytes)
			}
			delta.SetBytes(op.Value.Bytes)
			patch[op.Key] = &Value{Bytes: sum.Add(&sum, &delta).Bytes(), Vtyp: op.Value.Vtyp}
		}
	}
	return res, patch
}
