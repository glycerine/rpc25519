package zeusdb

import (
	"bytes"
	"encoding/binary"
	"math"
	"testing"

	"github.com/glycerine/rpc25519/tube"
	"github.com/glycerine/yogadb"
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

func TestPreHLCRecords(t *testing.T) {
	// Encode the actual former gob shape independently of the current structs.
	type oldValue struct {
		Bytes []byte
		Vtyp  uint64
	}
	type oldChange struct {
		Key   string
		Value *oldValue
	}
	type oldSlot struct {
		Origin          string
		Seq, Generation uint64
		Patch           []oldChange
	}
	type oldCheckpoint struct {
		Roster Roster
		Keys   map[string]*oldValue
	}
	payload := []byte{0, 0, 0, 0, 0, 0, 0, 7, 255}
	item := &oldValue{payload, 19}
	r := testRoster("a")
	raw, err := encode(oldCheckpoint{r, map[string]*oldValue{"x": item}})
	if err != nil {
		t.Fatal(err)
	}
	cp, err := decodeCheckpoint(raw)
	if err != nil {
		t.Fatal(err)
	}
	check := func(v *Value) {
		t.Helper()
		requireRecord(t, v, "x", payload, 19, 0)
	}
	check(cp.Keys["x"])

	dir := t.TempDir()
	d, err := openStore("a", dir, "cluster", "table", false)
	if err != nil {
		t.Fatal(err)
	}
	err = d.db.Update(func(tx *yogadb.WriteTx) error {
		if _, err := tx.Put("kx", item.Bytes, item.Vtyp); err != nil {
			return err
		}
		if err := putEncoded(tx, slotKey("a", 1), oldSlot{"a", 1, 0, []oldChange{{"x", item}}}); err != nil {
			return err
		}
		_, err := tx.Put("pa", binary.BigEndian.AppendUint64(nil, 1), 0)
		return err
	})
	d.close()
	if err != nil {
		t.Fatal(err)
	}
	d, err = openStore("b", dir, "cluster", "table", false)
	if err != nil {
		t.Fatal(err)
	}
	defer d.close()
	snap, err := d.snapshot(true)
	if err != nil {
		t.Fatal(err)
	}
	check(snap.Keys["x"])
	if len(snap.Pending) != 1 || len(snap.Pending[0].Patch) != 1 {
		t.Fatal(snap.Pending)
	}
	check(snap.Pending[0].Patch[0].Value)
	keys, err := recoverCut(nil, []Snapshot{{Available: true, Uninstalled: true}, snap})
	if err != nil {
		t.Fatal(err)
	}
	check(keys["x"])
	cp.Keys = keys
	cp.Roster = testRoster("b")
	if err := d.install("b", cp); err != nil {
		t.Fatal(err)
	}
	snap, err = d.snapshot(true)
	if err != nil {
		t.Fatal(err)
	}
	check(snap.Keys["x"])
}
