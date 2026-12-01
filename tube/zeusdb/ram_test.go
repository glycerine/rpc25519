package zeusdb

// Tests for ConfigZeus.RAM_only: a replica with no YogaDB store. Its
// recovery evidence is the in-memory image of its last installed view, so
// these check that the image says what a disk would have said, and that a
// view change recovers from it.

import (
	"maps"
	"testing"
)

func sameRecord(a, b *Value) bool {
	if a == nil || b == nil {
		return a == b
	}
	return a.Key == b.Key && a.Hlc == b.Hlc && matchesPayload(a, b)
}

func sameSlots(a, b []Slot) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		x, y := a[i], b[i]
		if x.Origin != y.Origin || x.Seq != y.Seq || x.Generation != y.Generation || x.Clock != y.Clock || len(x.Patch) != len(y.Patch) {
			return false
		}
		for j := range x.Patch {
			if x.Patch[j].Key != y.Patch[j].Key || !sameRecord(x.Patch[j].Value, y.Patch[j].Value) {
				return false
			}
		}
	}
	return true
}

// machine.image is the witness of a RAM-only replica. After any history it
// must equal what replicaStore.snapshot reads from the disk of a persistent
// replica that went through the same history: validated slots gone from the
// pending set, unvalidated ones present, deletions absent, prefixes equal.
func TestRAMImageMatchesDiskSnapshot(t *testing.T) {
	cp := Checkpoint{Roster: testRoster("a", "b"), Clock: 5,
		Keys: map[string]*Value{"old": {Key: "old", Val: []byte("o"), Vtyp: 7, Hlc: 5}, "gone": {Key: "gone", Val: []byte("g"), Vtyp: 7, Hlc: 4}}}
	disk, err := openStore("b", "zeusdb-image", "cluster", "table", true)
	if err != nil {
		t.Fatal(err)
	}
	defer disk.close()
	if err := disk.install("b", cp); err != nil {
		t.Fatal(err)
	}
	live := func() bool { return true }
	a := newMachine("a", cp, nil, live)  // the owner of every key
	b := newMachine("b", cp, disk, live) // persistent follower under test
	compare := func(stage string) {
		t.Helper()
		// The disk may still hold the journal rows of validated slots; they
		// are deleted with the next write. Recovery must not replay them: a
		// store reporting them next to one that reports the exact image
		// yields a plan with nothing for either to replay.
		lagging, err := disk.snapshot(false)
		if err != nil {
			t.Fatal(err)
		}
		exact := b.image(false)
		plan, err := planView(laterRoster("x", "y"), map[string]Report{"x": heldReport(cp.Roster, exact), "y": heldReport(cp.Roster, lagging)})
		if err != nil || len(plan.Tail) != 0 {
			t.Fatalf("%s: retired journal rows entered the plan: %+v, %v", stage, plan.Tail, err)
		}
		for _, snap := range []Snapshot{exact, lagging} {
			if slots, ok := plan.missing(true, cp.Roster.View, snap.Seen); !ok || len(slots) != 0 {
				t.Fatalf("%s: a store has %d slots to replay, ok=%t", stage, len(slots), ok)
			}
		}
		if err := disk.flushRetired(); err != nil {
			t.Fatal(err)
		}
		for _, full := range []bool{true, false} {
			want, err := disk.snapshot(full)
			if err != nil {
				t.Fatal(err)
			}
			got := b.image(full)
			if got.Clock != want.Clock || !maps.Equal(got.Seen, want.Seen) ||
				!sameSlots(got.Pending, want.Pending) || !maps.EqualFunc(got.Keys, want.Keys, sameRecord) || (got.Keys == nil) != (want.Keys == nil) {
				t.Fatalf("%s, full=%t: in-memory image %+v differs from the disk snapshot %+v", stage, full, got, want)
			}
		}
	}
	compare("fresh install")

	// One transaction all the way through validation at b.
	first := submit(t, a, Transaction{txPut("x", "1"), {Kind: Delete, Key: "gone"}})
	for range 6 {
		drive([]*machine{a, b})
	}
	if got := <-first.result; got.err != nil || !b.readable([]string{"x"}) {
		t.Fatalf("setup: first transaction not validated at b: %v", got.err)
	}
	compare("after a validated slot")

	// Two more, pipelined, installed at b and not yet validated there.
	submit(t, a, Transaction{txPut("x", "2"), txPut("y", "2")})
	submit(t, a, Transaction{{Kind: Add, Key: "old", Value: &Value{Val: []byte{1}, Vtyp: 7}}, txGet("x")})
	b.receive(a.packet("b"))
	if len(b.journal["a"]) != 2 || b.readable([]string{"y"}) {
		t.Fatalf("setup: b should hold two unvalidated slots, has %d", len(b.journal["a"]))
	}
	compare("with two pending slots")
}
