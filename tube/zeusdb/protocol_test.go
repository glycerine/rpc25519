package zeusdb

import (
	"bytes"
	"context"
	"errors"
	"maps"
	"os"
	"os/exec"
	"path/filepath"
	"testing"

	"github.com/glycerine/rpc25519/tube"
	"github.com/glycerine/yogadb"
)

func word(s string) *Value { return &Value{Val: []byte(s), Vtyp: 7} }
func txPut(k, v string) Op { return Op{Put, k, word(v)} }
func txGet(k string) Op    { return Op{Kind: Get, Key: k} }

// testRoster is view (1, 1) of ids, each named after its id and each with
// tenure since the first view, as members of a long-standing roster have.
func testRoster(ids ...string) Roster {
	v := Roster{View: tube.RMVersionTuple{CzarLeaseEpoch: 1, WithinCzarVersion: 1}, Members: map[string]string{}, Tenure: map[string]Tenure{}}
	for _, id := range ids {
		v.Members[id] = id
		v.Tenure[id] = Tenure{Epoch: 1}
	}
	return v
}

// laterRoster is a view after testRoster with the same standing.
func laterRoster(ids ...string) Roster {
	v := testRoster(ids...)
	v.View.WithinCzarVersion++
	return v
}

// heldReport is the report of a store that last installed header.
func heldReport(header Roster, snap Snapshot) Report {
	return Report{Held: true, Header: header.View, Seen: snap.Seen, Pending: snap.Pending, Clock: snap.Clock}
}

// replay applies slots to a copy of keys.
func replay(keys map[string]*Value, slots []Slot) map[string]*Value {
	out := maps.Clone(keys)
	if out == nil {
		out = map[string]*Value{}
	}
	for _, s := range slots {
		for _, c := range s.Patch {
			if c.Value == nil {
				delete(out, c.Key)
			} else {
				out[c.Key] = c.Value
			}
		}
	}
	return out
}
func cluster(ids ...string) []*machine {
	cp := Checkpoint{Roster: testRoster(ids...)}
	var out []*machine
	for _, id := range ids {
		out = append(out, newMachine(id, cp, nil, func() bool { return true }))
	}
	return out
}
func submit(t *testing.T, m *machine, tx Transaction) *call {
	t.Helper()
	p, keys, ro, err := tx.prepare()
	if err != nil {
		t.Fatal(err)
	}
	c := &call{tx: p, keys: keys, readOnly: ro, result: make(chan callResult, 1)}
	m.queue = append(m.queue, c)
	m.progress()
	return c
}
func drive(nodes []*machine) {
	for _, src := range nodes {
		src.progress()
		for _, dst := range nodes {
			if src != dst {
				dst.receive(src.packet(dst.id))
			}
		}
	}
}
func complete(t *testing.T, nodes []*machine, c *call) Result {
	t.Helper()
	for range 120 {
		select {
		case got := <-c.result:
			if got.err != nil {
				t.Fatal(got.err)
			}
			return got.res
		default:
			drive(nodes)
		}
	}
	t.Fatal("transaction did not complete")
	return Result{}
}
func TestTransactions(t *testing.T) {
	ms := cluster("a", "b", "c")
	out := complete(t, ms, submit(t, ms[1], Transaction{txPut("x", "1"), txGet("x"), txPut("y", "2")}))
	if !out.Applied || out.Before[0] != nil || !matchesPayload(out.Before[1], word("1")) {
		t.Fatal(out)
	}
	bad := complete(t, ms, submit(t, ms[2], Transaction{txPut("x", "lost"), {Check, "y", &Value{Val: []byte("2"), Vtyp: 8}}, txPut("z", "lost")}))
	if bad.Applied || len(bad.Before) != 2 {
		t.Fatal(bad)
	}
	out = complete(t, ms, submit(t, ms[0], Transaction{txGet("x"), txGet("y"), txGet("z")}))
	if !matchesPayload(out.Before[0], word("1")) || !matchesPayload(out.Before[1], word("2")) || out.Before[2] != nil {
		t.Fatal(out)
	}
	complete(t, ms, submit(t, ms[1], Transaction{txPut("empty", ""), {Kind: Delete, Key: "x"}}))
	out = complete(t, ms, submit(t, ms[2], Transaction{txGet("x"), txGet("empty")}))
	if out.Before[0] != nil || !matchesPayload(out.Before[1], word("")) {
		t.Fatal(out)
	}
	for _, tx := range []Transaction{nil, {{Kind: Kind(255)}}, {{Kind: Put}}, {{Get, "x", word("bogus")}}} {
		if _, _, _, err := tx.prepare(); err == nil {
			t.Fatal("invalid program accepted", tx)
		}
	}
}
func TestPipelinedCommitAndStalePackets(t *testing.T) {
	ms := cluster("a", "b", "c")
	a, b, c := ms[0], ms[1], ms[2]
	one := submit(t, a, Transaction{txPut("x", "1"), txPut("y", "1")})
	inv := a.packet("b")
	b.receive(inv)
	b.receive(inv)
	two := submit(t, a, Transaction{txGet("x"), txPut("y", "2")})
	if len(a.slots) != 2 || a.val[a.id] != 0 || b.readable([]string{"x", "y"}) {
		t.Fatal("early publication or serialization of independent pipeline slots")
	}
	b.receive(a.packet("b"))
	ack := b.packet("a")
	a.receive(ack)
	old := ack
	old.View.CzarLeaseEpoch--
	old.From = "c"
	a.receive(old)
	if a.val["a"] != 0 {
		t.Fatal("counted a stale ACK")
	}
	inv.To = "c"
	c.receive(inv)
	a.receive(c.packet("a"))
	if a.val["a"] != 1 {
		t.Fatal(a.val)
	}
	b.receive(a.packet("b"))
	if b.readable([]string{"y"}) {
		t.Fatal("old validation exposed younger value")
	}
	if got := complete(t, ms, one); !got.Applied {
		t.Fatal(got)
	}
	if got := complete(t, ms, two); !matchesPayload(got.Before[0], word("1")) {
		t.Fatal(got)
	}
	for range 6 {
		drive(ms)
	}
	if len(a.slots) != 0 || len(b.journal["a"]) != 0 {
		t.Fatal("finished slots retained")
	}
}
func TestReaderGetsReservedTurn(t *testing.T) {
	ms := cluster("a", "b")
	writer := submit(t, ms[0], Transaction{txPut("x", "first")})
	ms[1].receive(ms[0].packet("b"))
	reader := submit(t, ms[1], Transaction{txGet("x")})
	if reader.ticket == 0 {
		t.Fatal("invalid read did not enter ownership queue")
	}
	for range 100 {
		submit(t, ms[0], Transaction{txPut("x", "next")})
		drive(ms)
		select {
		case got := <-reader.result:
			if got.err != nil || !got.res.Applied {
				t.Fatal(got)
			}
			complete(t, ms, writer)
			return
		default:
		}
	}
	t.Fatal("reader starved under sustained writer arrivals")
}
func TestCrashDisk(t *testing.T) {
	const child = "ZEUSDB_CRASH_TEST_DIR"
	if dir := os.Getenv(child); dir != "" {
		d, err := openStore("a", dir, "c", "t", false)
		if err != nil {
			t.Fatal(err)
		}
		cp := Checkpoint{Roster: testRoster("a", "b")}
		if err = d.install("a", cp); err != nil {
			t.Fatal(err)
		}
		if err = d.accept(Slot{Origin: "a", Seq: 1, Clock: 123, Patch: []Change{{"x", &Value{Key: "x", Val: []byte("both"), Vtyp: 7, Hlc: 123}}, {"y", &Value{Key: "y", Val: []byte("both"), Vtyp: 7, Hlc: 123}}}}); err != nil {
			t.Fatal(err)
		}
		os.Exit(83) // lose the process before any ACK, VAL or clean close
	}
	dir := t.TempDir()
	command := exec.Command(os.Args[0], "-test.run=^TestCrashDisk$")
	command.Env = append(os.Environ(), child+"="+dir)
	output, err := command.CombinedOutput()
	var exit *exec.ExitError
	if !errors.As(err, &exit) || exit.ExitCode() != 83 {
		t.Fatalf("child %v: %s", err, output)
	}
	d, err := openStore("fresh", dir, "c", "t", false)
	if err != nil {
		t.Fatal(err)
	}
	defer d.close()
	snap, err := d.snapshot(true)
	if err != nil || snap.Seen["a"] != 1 || len(snap.Pending) != 1 {
		t.Fatal(snap, err)
	}
	// The slot was accepted and never acknowledged. A view change keeps
	// it: the store that holds it is current, so the image takes its prefix.
	header := testRoster("a", "b")
	next := laterRoster("fresh")
	plan, err := planView(next, map[string]Report{"fresh": heldReport(header, snap)})
	if err != nil || snap.Clock != 123 || plan.Cut["a"] != 1 || plan.Clock != 123 {
		t.Fatal(snap.Clock, plan, err)
	}
	slots, ok := plan.missing(true, header.View, snap.Seen)
	if !ok || len(slots) != 0 {
		t.Fatalf("the store that holds the whole cut has to replay %d slots, ok=%t", len(slots), ok)
	}
	for _, key := range []string{"x", "y"} {
		requireRecord(t, snap.Keys[key], key, []byte("both"), 7, 123)
	}
	if err := d.validate("a", 0, 1); err != nil {
		t.Fatal(err)
	}
	snap, err = d.snapshot(true)
	if err != nil || len(snap.Pending) != 0 || len(snap.Keys) != 2 {
		t.Fatal(snap, err)
	}
	if _, err := openStore("other", dir, "c", "t", false); err == nil {
		t.Fatal("opened database twice")
	}
	if _, err := separateDataDir(filepath.Join(dir, "raft", "child"), filepath.Join(dir, "raft")); err == nil {
		t.Fatal("overlapped Tube database")
	}
}
func TestUnionOfSurvivorPrefixes(t *testing.T) {
	mk := func(o, k string) Snapshot {
		v := word(o)
		return Snapshot{Keys: map[string]*Value{k: v}, Seen: map[string]uint64{o: 1}, Pending: []Slot{{Origin: o, Seq: 1, Patch: []Change{{k, v}}}}}
	}
	// Each survivor accepted a slot of its own that the other never saw.
	old, next := testRoster("a", "b"), laterRoster("a", "b")
	a, b := mk("a", "x"), mk("b", "y")
	plan, err := planView(next, map[string]Report{"a": heldReport(old, a), "b": heldReport(old, b)})
	if err != nil || plan.Cut["a"] != 1 || plan.Cut["b"] != 1 || len(plan.Tail) != 2 {
		t.Fatal(plan, err)
	}
	for id, snap := range map[string]Snapshot{"a": a, "b": b} {
		slots, ok := plan.missing(true, old.View, snap.Seen)
		if !ok || len(slots) != 1 || slots[0].Origin == id {
			t.Fatalf("%s must replay exactly the other survivor's slot, got %+v ok=%t", id, slots, ok)
		}
		if got := replay(snap.Keys, slots); !maps.EqualFunc(got, map[string]*Value{"x": word("a"), "y": word("b")}, matchesPayload) {
			t.Fatalf("%s arrives at %v", id, got)
		}
	}
	b.Pending = nil
	if _, err := planView(next, map[string]Report{"a": heldReport(old, a), "b": heldReport(old, b)}); err == nil {
		t.Fatal("missing tail accepted")
	}
}
func TestRecheckLeaseAndCopyInput(t *testing.T) {
	m := cluster("a")[0]
	live := true
	m.leased = func() bool { return live }
	v := word("before")
	c := submit(t, m, Transaction{{Put, "x", v}})
	copy(v.Val, []byte("after!"))
	live = false
	m.progress()
	select {
	case <-c.result:
		t.Fatal("answered under expired lease")
	default:
	}
	m.abort(ErrUnavailable)
	if got := <-c.result; !errors.Is(got.err, ErrOutcomeUnknown) {
		t.Fatal(got)
	}
	if !bytes.Equal(m.keys["x"].Val, []byte("before")) {
		t.Fatal("caller changed durable proposal")
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	s := &Service{events: make(chan func()), done: make(chan struct{})}
	if _, err := s.Transact(ctx, Transaction{txGet("x")}); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}

func TestFailedDurableInstallCannotAck(t *testing.T) {
	d, err := openStore("b", t.TempDir(), "cluster", "table", false)
	if err != nil {
		t.Fatal(err)
	}
	defer d.close()
	cp := Checkpoint{Roster: testRoster("a", "b"), Keys: map[string]*Value{"x": {Key: "x", Val: []byte("old"), Vtyp: 7}}}
	if err := d.install("b", cp); err != nil {
		t.Fatal(err)
	}
	b := newMachine("b", cp, d, func() bool { return true })
	// The first Put succeeds inside WriteTx. The second exceeds YogaDB's
	// supported key size, so the transaction must roll back both data and slot.
	longKey := string(make([]byte, yogadb.MaxKeySize+1))
	s := Slot{Origin: "a", Seq: 1, Patch: []Change{{"x", &Value{Key: "x", Val: []byte("partial")}}, {longKey, &Value{Key: longKey, Val: []byte("invalid")}}}}
	b.receive(Packet{View: cp.Roster.View, From: "a", To: "b", Slots: []Slot{s}})
	if b.err == nil || b.seen["a"] != 0 || !matchesPayload(b.keys["x"], word("old")) {
		t.Fatalf("failed write accepted: error=%v seen=%v", b.err, b.seen)
	}
	snap, err := d.snapshot(true)
	if err != nil || snap.Seen["a"] != 0 || len(snap.Pending) != 0 || !matchesPayload(snap.Keys["x"], word("old")) {
		t.Fatalf("partial disk state %+v %v", snap, err)
	}
}

func TestIndependentPipelinesAndLateGrant(t *testing.T) {
	ms := cluster("a", "b", "c")
	a, b := ms[0], ms[1]
	complete(t, ms, submit(t, b, Transaction{txPut("y", "initial")}))
	for range 12 {
		drive(ms)
	}
	old := a.packet(b.id)
	if !a.owns("a", []string{"x"}) || !b.owns("b", []string{"y"}) {
		t.Fatal("setup lost independent ownership")
	}
	left := submit(t, a, Transaction{txPut("x", "left")})
	right := submit(t, b, Transaction{txPut("y", "right")})
	if len(a.slots) != 1 || len(b.slots) != 1 || len(a.requests) != 0 {
		t.Fatal("disjoint owners did not issue concurrently")
	}
	complete(t, ms, left)
	complete(t, ms, right)
	complete(t, ms, submit(t, ms[2], Transaction{txPut("x", "both"), txPut("y", "both")}))
	for range 12 {
		drive(ms)
	}
	b.receive(old)
	for _, m := range ms {
		if !m.owns("c", []string{"x", "y"}) || m.mark%phases != released {
			t.Fatal("late grant reopened prior owner")
		}
	}
}

func TestExchangeOnlyOnNewWorkOrRepair(t *testing.T) {
	m := cluster("a", "b")[0]
	var last exchangeMarks
	if _, send := m.needsExchange("b", last, true); send {
		t.Fatal("idle repair would send a packet")
	}
	submit(t, m, Transaction{txPut("x", "first")})
	last, send := m.needsExchange("b", last, false)
	if !send {
		t.Fatal("new slot must start an exchange")
	}
	if _, send = m.needsExchange("b", last, false); send {
		t.Fatal("unchanged work would trigger an immediate duplicate")
	}
	if _, send = m.needsExchange("b", last, true); !send {
		t.Fatal("missing acknowledgement must allow repair")
	}
	submit(t, m, Transaction{txPut("y", "second")})
	if _, send = m.needsExchange("b", last, false); !send {
		t.Fatal("slot accepted during prior exchange must send immediately")
	}
}

func TestNextOwnershipTicketDuringRelease(t *testing.T) {
	m := cluster("a", "b", "c")[0]
	old := Ticket{Origin: "b", Seq: 1, Keys: []string{"x"}}
	other := Ticket{Origin: "c", Seq: 1, Keys: []string{"y"}}
	next := Ticket{Origin: "b", Seq: 2, Keys: []string{"z"}}
	m.grant = old
	m.requests = []Ticket{old, other}
	m.remember(next)
	m.remember(old)
	m.remember(next)
	m.remember(Ticket{Origin: "b", Seq: 3, Keys: next.Keys})
	if len(m.requests) != 2 || m.afterGrant.Origin != next.Origin || m.afterGrant.Seq != next.Seq {
		t.Fatalf("unexpected queued requests %+v or deferred ticket %+v", m.requests, m.afterGrant)
	}
	m.mark, m.directive = phases, phases
	m.peers["b"], m.peers["c"] = Packet{Reached: phases}, Packet{Reached: phases}
	m.advanceDirectory()
	if len(m.requests) != 2 || m.requests[0].Origin != other.Origin || m.requests[1].Origin != next.Origin ||
		m.requests[1].Seq != next.Seq || m.afterGrant.Seq != 0 {
		t.Fatalf("unexpected FIFO after release: %+v", m.requests)
	}
}

func TestOwnedWriteWaitsForWindowWithoutHandoff(t *testing.T) {
	ms := cluster("a", "b", "c")
	a := ms[0]
	for range window {
		submit(t, a, Transaction{txPut("x", "initial")})
	}
	next := submit(t, a, Transaction{txPut("x", "next")})
	if len(a.slots) != window || len(a.queue) != 1 || next.ticket != 0 || a.directive != 0 {
		t.Fatalf("full window: slots=%d queued=%d ticket=%d directive=%d", len(a.slots), len(a.queue), next.ticket, a.directive)
	}
	if res := complete(t, ms, next); !res.Applied || !matchesPayload(res.Before[0], word("initial")) || a.directive != 0 {
		t.Fatalf("queued write: result=%+v directive=%d", res, a.directive)
	}
}
