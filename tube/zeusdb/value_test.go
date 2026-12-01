package zeusdb

import (
	"bytes"
	"math"
	"testing"

	"github.com/glycerine/rpc25519/tube"
)

func requireRecord(t *testing.T, got *Value, key string, val []byte, vtyp uint64, hlc tube.HLC) {
	t.Helper()
	if got == nil || got.Key != key || got.Hlc != hlc || got.Vtyp != vtyp || !bytes.Equal(got.Val, val) {
		t.Fatalf("record %+v, want key %q value %x type %d HLC %d", got, key, val, vtyp, hlc)
	}
}

func TestTransactionRecordVersions(t *testing.T) {
	nodes := cluster("a", "b")
	future := tube.PhysicalTime48() + 1<<48
	input := &Value{Key: "x", Val: []byte{1}, Hlc: future, Vtyp: 17}
	put := complete(t, nodes, submit(t, nodes[0], Transaction{
		{Put, "x", input}, {Add, "y", &Value{Hlc: future + 10, Vtyp: 23}}, txGet("x"), txGet("y"),
	}))
	x, y := put.Before[2], put.Before[3]
	if x == nil || y == nil || x.Key != "x" || y.Key != "y" || x.Hlc <= future+10 || x.Hlc != y.Hlc ||
		x.Vtyp != 17 || !bytes.Equal(x.Val, []byte{1}) || y.Vtyp != 23 || len(y.Val) != 0 || input.Hlc != future {
		t.Fatalf("staged records x=%+v y=%+v input=%+v", x, y, input)
	}
	for _, n := range nodes {
		got := complete(t, nodes, submit(t, n, Transaction{txGet("x"), txGet("y")}))
		for i, want := range []*Value{x, y} {
			requireRecord(t, got.Before[i], want.Key, want.Val, want.Vtyp, want.Hlc)
		}
	}
	// Move ownership, check identical bytes with an unrelated timestamp, and
	// rewrite those same bytes. Check operands never advance the write clock.
	check := *x
	check.Hlc = math.MaxInt64
	again := complete(t, nodes, submit(t, nodes[1], Transaction{
		{Check, "x", &check}, {Put, "x", input}, txGet("x"),
	}))
	if !again.Applied || again.Before[0].Hlc != x.Hlc || again.Before[2].Hlc <= x.Hlc {
		t.Fatal(again)
	}
	kept := again.Before[2].Hlc
	bad := complete(t, nodes, submit(t, nodes[1], Transaction{
		{Add, "x", input}, {Check, "y", &Value{Vtyp: 22}},
	}))
	if bad.Applied {
		t.Fatal("type mismatch committed")
	}
	after := complete(t, nodes, submit(t, nodes[0], Transaction{txGet("x")}))
	if v := after.Before[0]; !matchesPayload(v, input) || v.Hlc != kept || v.Key != "x" {
		t.Fatalf("rolled back record changed: %+v", v)
	}
	for _, kind := range []Kind{Put, Add} {
		for _, v := range []*Value{{Key: "y"}, {Hlc: math.MaxInt64}} {
			if _, _, _, err := (Transaction{{kind, "x", v}}).prepare(); err == nil {
				t.Fatalf("accepted invalid %v input %+v", kind, v)
			}
		}
	}
}
