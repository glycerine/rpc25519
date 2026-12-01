package zeusdb

// Red tests for the findings in REVIEW.md. Each test names its finding
// (Z1, Z2, ...) and is expected to FAIL until that finding is fixed. They
// drive real machines with the in-memory helpers from protocol_test.go
// (cluster, submit, drive, complete); none needs the synctest build tag.
//
//	go test -count=1 -run '^TestReview' .
//
// Z5 needs real Tube membership and is in review_red_synctest_test.go.

import (
	"fmt"
	"math"
	"testing"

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
