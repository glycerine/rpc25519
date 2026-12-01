package zeusdb

// Tests for ConfigZeus.RAM_only: a replica with no YogaDB store. Its
// recovery evidence is the in-memory image of its last installed view, so
// these check that the image says what a disk would have said, and that a
// view change recovers from it.

import (
	"context"
	"errors"
	"maps"
	"testing"
	"time"

	"github.com/glycerine/rpc25519/tube"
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
		// are deleted with the next write. Recovery must not replay them:
		// with the exact image as baseline and the lagging disk as a second
		// witness, the cut is the baseline.
		lagging, err := disk.snapshot(false)
		if err != nil {
			t.Fatal(err)
		}
		exact := b.image(true)
		if cut, err := recoverCut(nil, []Snapshot{exact, lagging}); err != nil || !maps.EqualFunc(cut, exact.Keys, sameRecord) {
			t.Fatalf("%s: retired journal rows changed the recovered cut: %v", stage, err)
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
			if !got.Available || got.Uninstalled || got.Clock != want.Clock || !maps.Equal(got.Seen, want.Seen) ||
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

// ramService is a RAM-only Service around a manifest fake, with a goroutine
// standing in for Run's event loop.
func ramService(t *testing.T, id string, store *reviewStore, observed Roster, fetch snapshotFunc) *Service {
	t.Helper()
	s := &Service{id: id, member: &tube.RMember{}, store: store, fetch: fetch,
		ram:       &ramImage{view: diskView{Cluster: "cluster", Tablespace: "table", Joined: []string{id}}},
		transport: &circuitPeer{links: map[string]*peerLink{}},
		events:    make(chan func()), done: make(chan struct{}), observed: &observed}
	stop := make(chan struct{})
	go func() {
		for {
			select {
			case f := <-s.events:
				f()
			case <-stop:
				return
			}
		}
	}()
	t.Cleanup(func() { close(stop) })
	return s
}

// A RAM-only replica carries a transaction that only it installed across a
// view change. Nothing is on disk; the deposed machine is the sealed witness,
// and the next view starts from it.
func TestRAMOnlyReplicaIsItsOwnWitness(t *testing.T) {
	ctx := t.Context()
	past := time.Now().Add(-time.Hour) // every fence has passed
	v1 := testRoster("a", "b")
	v1.View.CzarLeaseUntilTm = past
	store := &reviewStore{}
	s := ramService(t, "a", store, v1, func(_ context.Context, id, _ string, _ Roster, _ bool) (Snapshot, error) {
		t.Errorf("asked %s for a snapshot although the local image is the only retained witness", id)
		return Snapshot{}, ErrUnavailable
	})
	if s.disk != nil {
		t.Fatal("a RAM-only service has a store")
	}
	if err := s.reconcile(ctx); err != nil { // genesis of the tablespace
		t.Fatal(err)
	}

	// A two-key write that the other member never acknowledges: installed
	// here, unpublished, its caller still waiting.
	program, keys, readOnly, err := Transaction{txPut("x", "pending"), txPut("y", "pending")}.prepare()
	if err != nil {
		t.Fatal(err)
	}
	c := &call{tx: program, keys: keys, readOnly: readOnly, result: make(chan callResult, 1)}
	var issued bool
	if err := s.onLoop(ctx, func() {
		if s.m == nil {
			return
		}
		s.grant = tube.OperatingLeaseRenewal{Vers: v1.View, Until: time.Now().Add(time.Hour)}
		s.m.queue = append(s.m.queue, c)
		s.m.progress()
		issued = len(s.m.slots) == 1 && !s.m.readable([]string{"x", "y"})
	}); err != nil || !issued {
		t.Fatalf("setup: the write was not issued (err=%v)", err)
	}

	// The silent member is dropped.
	v2 := testRoster("a")
	v2.View.WithinCzarVersion = v1.View.WithinCzarVersion + 1
	v2.View.CzarLeaseUntilTm = past
	if err := s.onLoop(ctx, func() { s.observe(v2) }); err != nil {
		t.Fatal(err)
	}
	if got := <-c.result; !errors.Is(got.err, ErrOutcomeUnknown) {
		t.Fatalf("the interrupted caller was told %v", got.err)
	}
	if err := s.reconcile(ctx); err != nil {
		t.Fatal(err)
	}

	if cp := store.published; cp == nil || !cp.Roster.View.VersionEqual(&v2.View) ||
		!matchesPayload(cp.Keys["x"], word("pending")) || !matchesPayload(cp.Keys["y"], word("pending")) {
		t.Fatalf("the activated checkpoint lost the transaction installed in memory: %+v", cp)
	}
	if err := s.onLoop(ctx, func() {
		head := s.header()
		if s.m == nil || !s.m.roster.View.VersionEqual(&v2.View) || !matchesPayload(s.m.keys["x"], word("pending")) {
			t.Error("the new view did not start from the recovered image")
		}
		if head.Owner != "a" || !head.Roster.View.VersionEqual(&v2.View) || s.ram.sealed != nil {
			t.Errorf("header after activation: owner=%q view=%s sealed kept=%t", head.Owner, head.Roster.View.Short(), s.ram.sealed != nil)
		}
	}); err != nil {
		t.Fatal(err)
	}
}

// A RAM-only incarnation that never installed a view it was listed in can
// say so, exactly as an opened and never installed disk does. It cannot
// vouch for a view that did not include it.
func TestRAMOnlyUninstalledAttestation(t *testing.T) {
	source := testRoster("a", "b")
	later := testRoster("a", "b")
	later.View.WithinCzarVersion = source.View.WithinCzarVersion + 1
	s := ramService(t, "b", &reviewStore{}, later, nil)
	var snap Snapshot
	var err error
	if e := s.onLoop(t.Context(), func() { snap, err = s.witness(source, true) }); e != nil {
		t.Fatal(e)
	}
	if err != nil || !snap.Available || !snap.Uninstalled {
		t.Fatalf("never-installed RAM member: %+v, %v", snap, err)
	}
	foreign := testRoster("a", "c")
	if e := s.onLoop(t.Context(), func() { snap, err = s.witness(foreign, true) }); e != nil {
		t.Fatal(e)
	}
	if err == nil || snap.Available {
		t.Fatalf("vouched for a view that never included it: %+v", snap)
	}
}
