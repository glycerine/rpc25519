package hermes

import (
	"context"
	"math"
	"testing"
	"time"
)

func TestCAShlc(t *testing.T) {
	record := &Value{Key: "k", Hlc: 31, Vtyp: 7, Value: []byte{0, 0xff}}
	legacy := &Value{Key: "k", Vtyp: 7}
	for _, tc := range []struct {
		name   string
		stored *Value
		expect *Value
		swap   bool
	}{
		{"match", record, record, true},
		{"different HLC", record, &Value{Hlc: 30, Vtyp: 7, Value: record.Value}, false},
		{"highest HLC", record, &Value{Hlc: math.MaxInt64, Vtyp: 7, Value: record.Value}, false},
		{"zero HLC", record, &Value{Vtyp: 7, Value: record.Value}, false},
		{"different type", record, &Value{Hlc: 31, Vtyp: 8, Value: record.Value}, false},
		{"different bytes", record, &Value{Hlc: 31, Vtyp: 7, Value: []byte{0xff}}, false},
		{"stored zero HLC", legacy, &Value{Vtyp: 7}, true},
		{"create absent", nil, nil, true},
		{"expected absence", legacy, nil, false},
		{"expected present", nil, &Value{}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := newFixture(t, "a").nodes["a"]
			if tc.stored != nil {
				r.cell("k").state = KeyState{Value: tc.stored, Clock: tc.stored.Hlc, Revision: 1, ID: 1}
				r.clock = tc.stored.Hlc
			}
			s := &Service{replica: r, period: time.Second}
			ctx, cancel := context.WithTimeout(t.Context(), time.Second)
			defer cancel()
			write := &Value{Vtyp: 9} // the entire replacement fits in the type
			got, err := s.CAShlc(ctx, "k", 2, tc.expect, write)
			if err != nil || got.Swapped != tc.swap || !got.Before.Equal(tc.stored) {
				t.Fatalf("CAShlc returned swapped=%t before=%+v err=%v", got.Swapped, got.Before, err)
			}
			read, err := s.Do(ctx, Request{Key: "k", ID: 3})
			if err != nil {
				t.Fatal(err)
			}
			if tc.swap {
				if !resultMatches("k", read, Result{Before: write}) || tc.stored != nil && read.Before.Hlc <= tc.stored.Hlc {
					t.Fatalf("replacement has wrong value or version: %+v", read.Before)
				}
			} else if !read.Before.Equal(tc.stored) {
				t.Fatalf("failed comparison changed the record to %+v", read.Before)
			}
		})
	}
}

func TestEarlyValidationReplay(t *testing.T) {
	f := newFixture(t, "a", "b", "c")
	a, b, c := f.nodes["a"], f.nodes["b"], f.nodes["c"]
	q := Request{ID: 1, Kind: Put, Write: Bytes("x")}
	a.Try(q)
	invs := a.Tick()
	inv := packetTo(t, invs, "c", Invalidate)
	early := inv
	early.Kind = Validate
	early.State = nil
	c.Deliver(early)
	c.Deliver(inv)
	if _, done, _ := c.Try(Request{ID: 2}); done {
		t.Fatal("VAL accepted before INV")
	}
	// Lose all subsequent VALs and first ACKs. A and B remain alive.
	b.Deliver(packetTo(t, invs, "b", Invalidate))
	replay := c.Tick()
	for _, m := range replay {
		replies := f.nodes[m.To].Deliver(m)
		c.Deliver(packetTo(t, replies, "c", Acknowledge))
	}
	requireResult(t, c, Request{ID: 2}, Result{Before: q.Write})
}
