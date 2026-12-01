package zeusdb

// Regression tests for the findings in REVIEW.md. Each test names its finding
// (Z1, Z2, ...). Z1 to Z4 were red on the reviewed tree and are green with the
// fixes described there; Z7 was added together with its change. They
// drive real machines with the in-memory helpers from protocol_test.go
// (cluster, submit, drive, complete); none needs the synctest build tag.
//
//	go test -count=1 -run '^TestReview' .
//
// Z5 needs real Tube membership and is in review_red_synctest_test.go.

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"math"
	"slices"
	"testing"
	"time"

	"github.com/glycerine/rpc25519/tube"
)

// ownKeys gives each node one key and lets each acquire it with no other
// traffic, so the test starts from the steady state the design describes:
// "A local transaction that already owns its footprint bypasses the directory."
func ownKeys(t *testing.T, ms []*machine) map[string]string {
	t.Helper()
	own := map[string]string{}
	for _, m := range ms {
		own[m.id] = "key-of-" + m.id
		complete(t, ms, submit(t, m, Transaction{txPut(own[m.id], "seed")}))
		for range 12 {
			drive(ms)
		}
	}
	for _, m := range ms {
		if !m.owns(m.id, []string{own[m.id]}) || m.mark%phases != released || len(m.queue) != 0 {
			t.Fatalf("setup: %s does not own %s in a released roster", m.id, own[m.id])
		}
	}
	return own
}

// closedLoop keeps exactly one write outstanding per node, each to the key
// that node already owns, and returns how many completed.
type closedLoop struct {
	t       *testing.T
	ms      []*machine
	own     map[string]string
	pending map[string]*call
	serial  int
}

func (l *closedLoop) run(rounds int, during func(round int)) (done int) {
	l.t.Helper()
	for round := range rounds {
		for _, m := range l.ms {
			if c := l.pending[m.id]; c != nil {
				select {
				case got := <-c.result:
					if got.err != nil {
						l.t.Fatal(got.err)
					}
					done++
					l.pending[m.id] = nil
				default:
				}
			}
			if l.pending[m.id] == nil {
				l.serial++
				l.pending[m.id] = submit(l.t, m, Transaction{txPut(l.own[m.id], fmt.Sprint(l.serial))})
			}
		}
		if during != nil {
			during(round)
		}
		drive(l.ms)
	}
	return done
}

// Z1. While any ownership transfer is in progress, progress() gives the head
// of every node's queue a ticket, even when that call only touches keys the
// node already owns and could run the moment the roster is released. Each
// ticket is another full freeze/grant/release, during which the other nodes'
// next calls are ticketed in turn. Under steady load a single transfer
// therefore switches the whole cluster from local execution to one
// transaction per handoff, and it never switches back.
func TestReviewZ1_OneTransferLeavesEveryNodeTicketing(t *testing.T) {
	ms := cluster("a", "b", "c")
	a, c := ms[0], ms[2]
	load := &closedLoop{t: t, ms: ms, own: ownKeys(t, ms), pending: map[string]*call{}}

	base := a.directive
	steady := load.run(200, nil)
	if a.directive != base {
		t.Fatalf("setup: steady state used the directory (%d steps)", a.directive-base)
	}

	// One transaction on one node needs a key it does not own.
	load.run(100, func(round int) {
		if round == 5 {
			submit(t, c, Transaction{txPut("somewhere-else", "x")})
		}
	})

	// Long after that transfer finished, with every transaction again
	// confined to keys its node owns:
	settled := a.directive
	after := load.run(200, nil)
	if extra := (a.directive - settled) / phases; extra != 0 {
		t.Fatalf("one unrelated ownership transfer left the cluster ticketing: %d further handoffs in 200 rounds "+
			"although no transaction needed new ownership; throughput fell from %d to %d transactions per 200 rounds",
			extra, steady, after)
	}
}

// Z1, read side. A read of a key whose latest version is validated is safe
// to sample in any ownership phase. During another node's freeze it is given
// a ticket instead, which costs a second cluster-wide handoff and moves write
// ownership of the key to the reader.
func TestReviewZ1_ValidReadDuringUnrelatedFreezeIsTicketed(t *testing.T) {
	ms := cluster("a", "b", "c")
	a, b, c := ms[0], ms[1], ms[2]
	complete(t, ms, submit(t, a, Transaction{txPut("x", "0")}))
	for range 12 {
		drive(ms)
	}
	w := submit(t, b, Transaction{txPut("y", "v")}) // b needs ownership of y
	a.receive(b.packet("a"))
	c.receive(a.packet("c")) // the freeze for b's request reaches c
	if c.mark%phases != frozen || !c.readable([]string{"x"}) {
		t.Fatalf("setup: c.mark=%d readable(x)=%t", c.mark, c.readable([]string{"x"}))
	}
	r := submit(t, c, Transaction{txGet("x")})
	complete(t, ms, w)
	if got := complete(t, ms, r); !matchesPayload(got.Before[0], word("0")) {
		t.Fatal(got)
	}
	for range 12 {
		drive(ms)
	}
	if r.ticket != 0 || a.directive != phases || !a.owns("a", []string{"x"}) {
		t.Fatalf("a read of a validated key during an unrelated freeze: ticket=%d, directory steps=%d (3 is the one transfer b asked for), a still owns x=%t",
			r.ticket, a.directive, a.owns("a", []string{"x"}))
	}
}

// Z2. A read that cannot be sampled at once (one of its keys has an installed
// but unvalidated write) joins the ownership queue, and the grant rewrites the
// owner of every key in its footprint to the reader's node. The reader only
// needed a quiescent sample. The writer now has to migrate the key back, so
// each such read costs two cluster-wide handoffs and a read/write mix on one
// key from two nodes ping-pongs its ownership.
func TestReviewZ2_BlockedReadTakesOwnershipFromWriter(t *testing.T) {
	ms := cluster("a", "b", "c")
	a, b := ms[0], ms[1]
	complete(t, ms, submit(t, a, Transaction{txPut("x", "0")}))
	for range 12 {
		drive(ms)
	}
	w := submit(t, a, Transaction{txPut("x", "1")})
	b.receive(a.packet("b")) // installed at b, not yet validated
	if b.readable([]string{"x"}) {
		t.Fatal("setup: b should hold an unvalidated write of x")
	}
	r := submit(t, b, Transaction{txGet("x")})
	complete(t, ms, w)
	if got := complete(t, ms, r); !matchesPayload(got.Before[0], word("1")) {
		t.Fatal(got)
	}
	for range 12 {
		drive(ms)
	}
	next := submit(t, a, Transaction{txPut("x", "2")})
	if !a.owns("a", []string{"x"}) || next.ticket != 0 {
		t.Fatalf("a read at b moved write ownership of x away from its writer (a owns x=%t); a's next write needs a migration (ticket=%d)",
			a.owns("a", []string{"x"}), next.ticket)
	}
}

// Z3. The owner folds a caller-supplied HLC into its clock with no upper
// bound. One write stamped MaxInt64-1 drives the clock to MaxInt64 at every
// member (the slot carries it) and into the checkpoint and the disk header.
// Every later Put or Add then fails with "write clock exhausted", on every
// key, at every node, across view changes and restarts.
//
// Rejecting the poisoned write is an acceptable outcome; losing all later
// writes is not.
func TestReviewZ3_CallerHLCExhaustsWriteClock(t *testing.T) {
	ms := cluster("a", "b", "c")
	poison := Transaction{{Put, "p", &Value{Val: []byte("x"), Hlc: tube.HLC(math.MaxInt64 - 1)}}}
	if program, keys, ro, err := poison.prepare(); err == nil {
		c := &call{tx: program, keys: keys, readOnly: ro, result: make(chan callResult, 1)}
		ms[0].queue = append(ms[0].queue, c)
		ms[0].progress()
		for range 20 {
			drive(ms)
		}
		select {
		case <-c.result:
		default:
			t.Fatal("setup: the first write neither completed nor failed")
		}
	}
	next := submit(t, ms[0], Transaction{txPut("other", "y")})
	for range 20 {
		drive(ms)
	}
	select {
	case got := <-next.result:
		if got.err != nil {
			t.Fatalf("an ordinary write after one far-future timestamp: %v (clocks a=%d b=%d c=%d, MaxInt64=%d)",
				got.err, ms[0].clock, ms[1].clock, ms[2].clock, int64(math.MaxInt64))
		}
	default:
		t.Fatal("an ordinary write after one far-future timestamp never completed")
	}
}

// Z4. The requester issues its reserved transaction as soon as the grant
// reaches it. If that R-INV reaches a peer before the driver's grant does,
// the peer declines it (wrong generation) and says nothing further. When the
// grant then arrives at the peer, neither side has anything that counts as
// new work: the requester does not know the peer advanced, and the peer only
// reports its phase to the driver. The reserved transaction sits until the
// requester's repair tick.
func TestReviewZ4_ReservedSlotWaitsForRepairTick(t *testing.T) {
	ms := cluster("a", "b", "c")
	a, b, c := ms[0], ms[1], ms[2]
	submit(t, b, Transaction{txPut("y", "v")})
	a.receive(b.packet("a")) // request reaches the driver, which freezes
	b.receive(a.packet("b"))
	c.receive(a.packet("c"))
	a.receive(b.packet("a"))
	a.receive(c.packet("a")) // both drained: the driver issues the grant
	b.receive(a.packet("b")) // the grant reaches the requester first
	if a.directive%phases != granted || len(b.slots) != 1 || c.mark%phases != frozen {
		t.Fatalf("setup: directive=%d b.slots=%d c.mark=%d", a.directive, len(b.slots), c.mark)
	}

	// What Service.sendPending does for b -> c, until b has nothing new.
	var bDelivered, cDelivered exchangeMarks
	for range 8 {
		marks, send := b.needsExchange("c", bDelivered, false)
		if !send {
			break
		}
		c.receive(b.packet("c"))
		reply := c.packet("b")
		bDelivered = marks
		b.receive(reply)
	}
	if c.seen["b"] != 0 {
		t.Fatal("setup: c should have declined a slot from a generation it has not installed")
	}

	c.receive(a.packet("c")) // now the grant reaches c
	if c.mark%phases != granted {
		t.Fatalf("setup: c.mark=%d", c.mark)
	}
	_, bSends := b.needsExchange("c", bDelivered, false)
	_, cSends := c.needsExchange("b", cDelivered, false)
	if !bSends && !cSends {
		t.Fatal("c can now accept b's reserved transaction, but neither b nor c will start an exchange before the repair tick")
	}
}

// reviewStore is a manifest that records what reconcile publishes.
type reviewStore struct {
	cp        Checkpoint
	revision  int64
	published *Checkpoint
}

func (m *reviewStore) Load(context.Context) (Checkpoint, int64, error) {
	return m.cp, m.revision, nil
}
func (m *reviewStore) Publish(_ context.Context, revision int64, cp Checkpoint) error {
	if revision != m.revision {
		return errors.New("stale manifest revision")
	}
	m.published = &cp
	m.cp, m.revision = cp, revision+1
	return nil
}

// reviewService builds a Service around a real in-memory store and a manifest
// fake, with a goroutine standing in for Run's event loop.
func reviewService(t *testing.T, id string, store *reviewStore, observed Roster, fetch snapshotFunc) *Service {
	t.Helper()
	disk, err := openStore(id, "zeusdb-review", "cluster", "table", true)
	if err != nil {
		t.Fatal(err)
	}
	s := &Service{id: id, member: &tube.RMember{}, disk: disk, store: store, fetch: fetch,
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
	t.Cleanup(func() { close(stop); disk.close() })
	return s
}

// Z7. recoverCut takes records from the first witness only. A member that is
// retained across the view change has its own sealed disk as that witness, so
// its peers are asked for a report (prefixes and pending slots), not for their
// whole database. A member with no local witness asks exactly one peer for
// the full image.
func TestReviewZ7_OnlyTheBaselineWitnessShipsRecords(t *testing.T) {
	past := time.Now().Add(-time.Hour) // the fence has long passed
	source := testRoster("a", "b", "c")
	source.View.CzarLeaseUntilTm = past
	record := func(k, v string) *Value { return &Value{Key: k, Val: []byte(v), Vtyp: 7} }
	// What b holds beyond the others: one slot from the departed origin c.
	extra := Slot{Origin: "c", Seq: 1, Patch: []Change{{"z", record("z", "from-c")}}}
	type ask struct {
		id   string
		full bool
	}

	t.Run("retained member", func(t *testing.T) {
		target := testRoster("a", "b")
		target.View.WithinCzarVersion = source.View.WithinCzarVersion + 1
		target.View.CzarLeaseUntilTm = past
		store := &reviewStore{cp: Checkpoint{Roster: source}, revision: 1}
		var asked []ask
		s := reviewService(t, "a", store, target, func(_ context.Context, id, _ string, _ Roster, full bool) (Snapshot, error) {
			asked = append(asked, ask{id, full})
			return Snapshot{Available: true, Seen: map[string]uint64{"c": 1}, Pending: []Slot{extra}}, nil
		})
		if err := s.disk.install("a", Checkpoint{Roster: source, Keys: map[string]*Value{"x": record("x", "local")}}); err != nil {
			t.Fatal(err)
		}
		if err := s.reconcile(t.Context()); err != nil {
			t.Fatal(err)
		}
		if len(asked) != 1 || asked[0] != (ask{"b", false}) {
			t.Fatalf("a retained member with its own sealed disk asked %+v; want one report from b", asked)
		}
		got := store.published
		if got == nil || !matchesPayload(got.Keys["x"], record("x", "local")) || !matchesPayload(got.Keys["z"], record("z", "from-c")) {
			t.Fatalf("recovered checkpoint %+v", got)
		}
	})

	t.Run("new member", func(t *testing.T) {
		target := testRoster("a", "b", "d")
		target.View.WithinCzarVersion = source.View.WithinCzarVersion + 1
		target.View.CzarLeaseUntilTm = past
		store := &reviewStore{cp: Checkpoint{Roster: source}, revision: 1}
		var asked []ask
		s := reviewService(t, "d", store, target, func(_ context.Context, id, _ string, _ Roster, full bool) (Snapshot, error) {
			asked = append(asked, ask{id, full})
			snap := Snapshot{Available: true, Seen: map[string]uint64{}}
			if full {
				snap.Keys = map[string]*Value{"x": record("x", "from-a")}
			}
			if id == "b" {
				snap.Seen["c"], snap.Pending = 1, []Slot{extra}
			}
			return snap, nil
		})
		if err := s.reconcile(t.Context()); err != nil {
			t.Fatal(err)
		}
		if len(asked) != 2 || asked[0] != (ask{"a", true}) || asked[1] != (ask{"b", false}) {
			t.Fatalf("a member with no local witness asked %+v; want the full image from a and a report from b", asked)
		}
		got := store.published
		if got == nil || !matchesPayload(got.Keys["x"], record("x", "from-a")) || !matchesPayload(got.Keys["z"], record("z", "from-c")) {
			t.Fatalf("recovered checkpoint %+v", got)
		}
	})

	// A report must never be mistaken for a baseline.
	if _, err := recoverCut(nil, []Snapshot{{Available: true, Seen: map[string]uint64{}}}); err == nil {
		t.Fatal("recoverCut accepted a baseline witness that carries no records")
	}
}

// stored opens an in-memory store installed as member id of roster, and a
// machine on top of it.
func stored(t *testing.T, id string, cp Checkpoint) (*replicaStore, *machine) {
	t.Helper()
	d, err := openStore(id, "zeusdb-review-"+id, "cluster", "table", true)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(d.close)
	if err := d.install(id, cp); err != nil {
		t.Fatal(err)
	}
	return d, newMachine(id, cp, d, func() bool { return true })
}

// Z7, second half. Installing a view deleted every row and wrote every record
// again, on every member, at every view change, however little had changed.
// The store already holds the previous view's image; only the difference
// needs writing.
func TestReviewZ7_InstallWritesOnlyTheDifference(t *testing.T) {
	record := func(k, v string, hlc tube.HLC) *Value { return &Value{Key: k, Val: []byte(v), Vtyp: 7, Hlc: hlc} }
	first := Checkpoint{Roster: testRoster("a", "b"), Clock: 10, Keys: map[string]*Value{}}
	for i := range 1000 {
		k := fmt.Sprintf("key-%04d", i)
		first.Keys[k] = record(k, "same", 5)
	}
	d, m := stored(t, "a", first)
	// Something left over from the old view's pipeline.
	if !m.install(Slot{Origin: "a", Seq: 1, Clock: 11, Patch: []Change{{"key-0001", record("key-0001", "pending", 11)}}}) {
		t.Fatal(m.err)
	}

	next := Checkpoint{Roster: testRoster("a", "b"), Clock: 12, Keys: maps.Clone(first.Keys)}
	next.Roster.View.WithinCzarVersion++
	next.Keys["key-0001"] = record("key-0001", "pending", 11) // already on disk from the slot
	next.Keys["key-0002"] = record("key-0002", "changed", 12) // new bytes
	next.Keys["key-0003"] = record("key-0003", "same", 12)    // same bytes, new version
	delete(next.Keys, "key-0004")                             // gone
	next.Keys["added"] = record("added", "new", 12)           // new key
	if err := d.install("a", next); err != nil {
		t.Fatal(err)
	}

	snap, err := d.snapshot(true)
	if err != nil {
		t.Fatal(err)
	}
	same := func(a, b *Value) bool { return a.Key == b.Key && a.Hlc == b.Hlc && matchesPayload(a, b) }
	if !maps.EqualFunc(snap.Keys, next.Keys, same) || len(snap.Pending) != 0 || len(snap.Seen) != 0 || snap.Clock != 12 {
		t.Fatalf("installed image is not the checkpoint: %d records, %d pending, seen=%v, clock=%d", len(snap.Keys), len(snap.Pending), snap.Seen, snap.Clock)
	}
	if got := d.lastInstall; got.written != 3 || got.removed != 1 || got.kept != 997 {
		t.Fatalf("install of a view that changed 3 records and dropped 1 out of 1000: wrote %d, removed %d, kept %d", got.written, got.removed, got.kept)
	}
}

// P1. Validating a slot only deletes its journal row, and it did so in a
// synchronous transaction of its own: two flushes per transaction at every
// replica. Recovery never needs that deletion to be prompt, because it only
// replays journal slots above the baseline's prefix and a validated slot is
// below it at every member.
func TestReviewP1_ValidationIsNotItsOwnSyncedTransaction(t *testing.T) {
	cp := Checkpoint{Roster: testRoster("a", "b")}
	d, b := stored(t, "b", cp)
	a := newMachine("a", cp, nil, func() bool { return true })
	submit(t, a, Transaction{txPut("x", "1")})
	b.receive(a.packet("b"))
	accepted := d.syncs
	a.receive(b.packet("a")) // a publishes
	b.receive(a.packet("b")) // b validates
	if !b.readable([]string{"x"}) {
		t.Fatal("setup: b should have validated the slot")
	}
	if extra := d.syncs - accepted; extra != 0 {
		t.Fatalf("validating one slot cost %d synchronous transaction(s) of its own", extra)
	}
	// The journal row still goes away, with the next write or on request.
	if err := d.flushRetired(); err != nil {
		t.Fatal(err)
	}
	if snap, err := d.snapshot(false); err != nil || len(snap.Pending) != 0 || snap.Seen["a"] != 1 {
		t.Fatalf("after the flush: %+v, %v", snap, err)
	}
}

// P2. Every slot was installed in its own synchronous transaction, at the
// owner and at each follower, so a window of eight pipelined transactions
// paid for eight flushes per replica.
func TestReviewP2_SlotsShareOneSyncedTransaction(t *testing.T) {
	cp := Checkpoint{Roster: testRoster("a", "b")}
	da, a := stored(t, "a", cp)
	db, b := stored(t, "b", cp)

	// Three calls are waiting when the owner's event loop gets to them.
	before := da.syncs
	var calls []*call
	for i := range 3 {
		program, keys, readOnly, err := Transaction{txPut(fmt.Sprintf("k%d", i), "v")}.prepare()
		if err != nil {
			t.Fatal(err)
		}
		c := &call{tx: program, keys: keys, readOnly: readOnly, result: make(chan callResult, 1)}
		a.queue = append(a.queue, c)
		calls = append(calls, c)
	}
	a.progress()
	if len(a.slots) != 3 {
		t.Fatalf("setup: owner issued %d of 3", len(a.slots))
	}
	if got := da.syncs - before; got != 1 {
		t.Fatalf("the owner issued 3 queued transactions with %d synchronous transactions", got)
	}

	// The follower receives all three in one packet.
	before = db.syncs
	b.receive(a.packet("b"))
	if b.seen["a"] != 3 {
		t.Fatalf("setup: follower accepted %d of 3", b.seen["a"])
	}
	if got := db.syncs - before; got != 1 {
		t.Fatalf("the follower accepted a packet of 3 slots with %d synchronous transactions", got)
	}
	for _, c := range calls {
		complete(t, []*machine{a, b}, c)
	}
}

// P3 (journal half). The journal row of a slot repeated every value of its
// patch, which the record rows written in the same transaction already hold.
// YogaDB flushes its value log for each large value, so that duplicate was
// one extra flush per slot. A journal row only has to say which keys the
// slot touched: recovery takes their values from the witness's records.
func TestReviewP3_JournalRowCarriesNoValues(t *testing.T) {
	payload := make([]byte, 4096)
	s := Slot{Origin: "member-a-incarnation", Seq: 7, Generation: 3, Clock: 99,
		Patch: []Change{{"some/key", &Value{Key: "some/key", Val: payload, Vtyp: 7, Hlc: 99}}}}
	if n := len(encodeJournal(s)); n > 64 {
		t.Fatalf("the journal row of a one-key slot is %d bytes; with a 4 KiB value it must stay small enough for YogaDB to keep inline (64)", n)
	}
}

// Recovery from disks whose journals hold keys only must select exactly the
// cut that the full slots give. Three followers hold different prefixes of
// one owner's pipeline, with overwrites, a deletion and a key that a later
// slot leaves alone.
func TestReviewP3_KeyOnlyJournalRecoversTheSameCut(t *testing.T) {
	cp := Checkpoint{Roster: testRoster("a", "b", "c", "d"), Clock: 1,
		Keys: map[string]*Value{"gone": {Key: "gone", Val: []byte("g"), Vtyp: 7, Hlc: 1}}}
	a := newMachine("a", cp, nil, func() bool { return true })
	var disks []*replicaStore
	var followers []*machine
	for _, id := range []string{"b", "c", "d"} {
		d, m := stored(t, id, cp)
		disks, followers = append(disks, d), append(followers, m)
	}
	pipeline := []Transaction{
		{txPut("x", "1"), txPut("y", "1")},
		{txPut("x", "2"), {Kind: Delete, Key: "gone"}},
		{txGet("x"), txPut("z", "3")},
		{txPut("y", "4"), {Kind: Delete, Key: "z"}},
	}
	// b gets one slot, c gets three, d gets all four.
	deliver := [][]int{{0}, {0, 1, 2}, {0, 1, 2, 3}}
	for i, tx := range pipeline {
		submit(t, a, tx)
		pkt := a.packet("")
		for f, upTo := range deliver {
			if slices.Contains(upTo, i) {
				p := pkt
				p.To = followers[f].id
				p.Slots = []Slot{a.slots[i].slot}
				followers[f].receive(p)
			}
		}
	}
	for f, m := range followers {
		if int(m.seen["a"]) != len(deliver[f]) {
			t.Fatalf("setup: %s holds %d slots, want %d", m.id, m.seen["a"], len(deliver[f]))
		}
	}
	// Every order of witnesses, from memory (full slots) and from disk.
	orders := [][]int{{0, 1, 2}, {2, 1, 0}, {1, 0, 2}, {0, 2, 1}}
	for _, order := range orders {
		var fromRAM, fromDisk []Snapshot
		for _, f := range order {
			fromRAM = append(fromRAM, followers[f].image(true))
			snap, err := disks[f].snapshot(len(fromDisk) == 0) // only the baseline ships records
			if err != nil {
				t.Fatal(err)
			}
			fromDisk = append(fromDisk, snap)
		}
		want, err := recoverCut(nil, fromRAM)
		if err != nil {
			t.Fatal(err)
		}
		got, err := recoverCut(nil, fromDisk)
		if err != nil {
			t.Fatal(err)
		}
		same := func(a, b *Value) bool { return a.Key == b.Key && a.Hlc == b.Hlc && matchesPayload(a, b) }
		if !maps.EqualFunc(got, want, same) {
			t.Fatalf("witness order %v: cut from disk %v differs from the cut of the full slots %v", order, got, want)
		}
		if !matchesPayload(got["x"], word("2")) || !matchesPayload(got["y"], word("4")) || got["z"] != nil || got["gone"] != nil {
			t.Fatalf("witness order %v: recovered %v", order, got)
		}
	}
}
