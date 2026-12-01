package hermes

// Regression tests for the findings in REVIEW.md. Each test names its finding
// (H1, H2, ...). Every one of them was red on the reviewed tree and is green
// with the fix described there. They
// drive the real Replica and Service handlers with the in-memory fixture
// from replica_test.go; none of them needs the synctest build tag.
//
//	go test -count=1 -run '^TestReview' .
//
// The findings that need real Tube membership or rpc25519 circuits (H8, H9)
// are in review_red_synctest_test.go, and H7 is in ../czar_hermes_review_red_test.go.

import (
	"context"
	"errors"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"math"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/glycerine/rpc25519/tube"
)

// H1. A read reply is parked at the replica under the caller-chosen ID and
// survives the next invalidation. A later, separate read invocation that
// reuses the ID (zero is the natural default for a read) collects that orphan
// while the replica is Invalid for a write that has already completed at its
// coordinator. The package contract only says "calls with the same key and ID
// must describe the same immutable request", which two reads of one key do.
func TestReviewH1_ReadIDReuseReturnsStaleValue(t *testing.T) {
	f := newFixture(t, "a", "b", "c")
	a, b, c := f.nodes["a"], f.nodes["b"], f.nodes["c"]
	s := &Service{replica: a, period: time.Hour} // an hour: no forwarding in this test
	const key = "k"
	read := Request{Key: key, ID: 0, Kind: Read}
	doRead := func() (Result, error) {
		ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
		defer cancel()
		return s.Do(ctx, read)
	}

	put1 := Request{Key: key, ID: 1, Kind: Put, Write: Bytes("v1")}
	b.Try(put1)
	inv1 := b.Tick()
	aAck1 := a.Deliver(packetTo(t, inv1, "a", Invalidate))

	// First invocation: queues behind the invalidation at A and times out.
	if _, err := doRead(); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("setup: the first read should time out behind the invalidation, got %v", err)
	}
	cAck1 := c.Deliver(packetTo(t, inv1, "c", Invalidate))
	a.Deliver(packetTo(t, cAck1, "a", Acknowledge)) // A validates v1 and parks a reply for the reader that left
	b.Deliver(packetTo(t, aAck1, "b", Acknowledge))
	b.Deliver(packetTo(t, cAck1, "b", Acknowledge))
	c.Deliver(packetTo(t, aAck1, "c", Acknowledge))
	requireResult(t, b, put1, Result{})

	// put2 completes at its coordinator. A has accepted it but has neither the
	// last peer ACK nor the VAL, so A is still Invalid.
	put2 := Request{Key: key, ID: 2, Kind: Put, Write: Bytes("v2")}
	b.Try(put2)
	inv2 := b.Tick()
	aAck2 := a.Deliver(packetTo(t, inv2, "a", Invalidate))
	cAck2 := c.Deliver(packetTo(t, inv2, "c", Invalidate))
	b.Deliver(packetTo(t, aAck2, "b", Acknowledge))
	b.Deliver(packetTo(t, cAck2, "b", Acknowledge))
	requireResult(t, b, put2, Result{Before: Bytes("v1")}) // the client of put2 has its response

	// A brand-new read invocation, strictly after put2 returned. It may wait
	// (A is Invalid) or return v2. It must not return v1.
	got, err := doRead()
	if err == nil && (got.Before == nil || string(got.Before.Value) != "v2") {
		t.Fatalf("stale read: a new invocation after put(v2) completed returned %q from an orphaned reply", got.Before.Value)
	}
}

// H2. The origin folds a caller-supplied HLC into the replica clock with no
// upper bound. One write stamped MaxInt64-1 drives the clock to MaxInt64,
// after which drive() silently refuses every later write on every key. The
// poisoned clock travels in INV and in checkpoints, so it reaches all members
// and survives view changes and restarts.
//
// Rejecting the poisoned write is an acceptable outcome; freezing is not.
func TestReviewH2_CallerHLCFreezesAllWrites(t *testing.T) {
	f := newFixture(t, "a", "b", "c")
	a, b := f.nodes["a"], f.nodes["b"]
	poison := Request{Key: "p", ID: 1, Kind: Put,
		Write: &Value{Value: []byte("x"), Hlc: tube.HLC(math.MaxInt64 - 1)}}
	if _, _, err := a.Try(poison); err == nil {
		queue := a.Tick()
		for len(queue) > 0 {
			m := queue[0]
			queue = append(queue[1:], f.nodes[m.To].Deliver(m)...)
		}
	}

	// A different replica, a different key, an ordinary write.
	next := Request{Key: "other", ID: 2, Kind: Put, Write: Bytes("y")}
	if _, _, err := b.Try(next); err != nil {
		t.Fatal(err)
	}
	if out := b.Tick(); len(out) == 0 {
		t.Fatalf("replica b can no longer propose any write: clock=%d (MaxInt64=%t)",
			b.clock, b.clock == math.MaxInt64)
	}
}

// H3. After a definitive conflict Service.do clears its base and then blocks
// in select until the next retry tick, although the replica is already Valid
// at the next revision and no further wake-up is coming. Every lost race
// costs one full retry period.
func TestReviewH3_ConflictRebaseWaitsForRetryTick(t *testing.T) {
	r := newFixture(t, "a").nodes["a"]
	s := &Service{replica: r, period: time.Hour}
	zero := uint64(0)
	// A competing update with a smaller ID is already queued at revision 0;
	// drive() will pick it ahead of ours, so ours loses revision 1.
	winner := Request{Key: "k", ID: 1, Kind: Put, Write: Bytes("winner")}
	if _, done, err := r.try(winner, &zero); done || err != nil {
		t.Fatal(done, err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 500*time.Millisecond)
	defer cancel()
	got, err := s.Do(ctx, Request{Key: "k", ID: 2, Kind: Put, Write: Bytes("loser")})
	if err != nil {
		t.Fatalf("Do stalled after losing one race on an idle single-member replica: %v", err)
	}
	if got.Before == nil || string(got.Before.Value) != "winner" {
		t.Fatalf("rebased update observed %+v", got.Before)
	}
}

// H4. Service.do treats every error except conflict/unknown as "not done yet".
// A deterministic client error from Replica.try (here: an ID already bound to
// a different pending command) is retried until the context expires and is
// then reported as a timeout.
func TestReviewH4_DoHidesPermanentErrors(t *testing.T) {
	f := newFixture(t, "a", "b")
	a := f.nodes["a"]
	s := &Service{replica: a, period: time.Hour}
	zero := uint64(0)
	if _, done, err := a.try(Request{Key: "k", ID: 5, Kind: Put, Write: Bytes("x")}, &zero); done || err != nil {
		t.Fatal(done, err)
	}
	a.admit("k") // stalls Invalid: b never answers
	ctx, cancel := context.WithTimeout(t.Context(), 300*time.Millisecond)
	defer cancel()
	// CAS with the same ID is a different command; a nonce-per-read fix for
	// H1 must not make this test pass by accident.
	_, err := s.Do(ctx, Request{Key: "k", ID: 5, Kind: FetchAdd, Write: Bytes("\x01")})
	if errors.Is(err, context.DeadlineExceeded) {
		// Reach the reuse check directly to show what Do should have returned.
		_, _, direct := a.try(Request{Key: "k", ID: 5, Kind: FetchAdd, Write: Bytes("\x01")}, &zero)
		t.Fatalf("Do reported a timeout; the replica's answer to the same request is: %v", direct)
	}
	if err == nil || !strings.Contains(err.Error(), "reused") {
		t.Fatalf("Do reported %v instead of the request-ID error from the replica", err)
	}
}

// H5. Every key named by a read or by a packet gets a permanent cell, even
// when nothing is stored there. Tick sorts and visits all cells under the
// replica mutex, so a client probing absent keys grows both memory and the
// time every other request waits.
func TestReviewH5_AbsentKeysLeakCells(t *testing.T) {
	f := newFixture(t, "a", "b")
	a := f.nodes["a"]
	for i := range uint64(1000) {
		requireResult(t, a, Request{Key: fmt.Sprintf("absent-%04d", i), ID: i}, Result{})
	}
	// A packet that is rejected outright also leaves a cell behind.
	a.Deliver(Message{View: f.v.View, From: "b", To: "a", Key: "never-written", Kind: Validate, Tag: Tag{Round: 9, Origin: "b"}})
	a.Tick() // give a reclaiming implementation its chance
	if n := len(a.cells); n > 8 {
		t.Fatalf("replica retains %d cells for keys that hold no data and have no work pending", n)
	}
}

// H6. open() compares the wall clock with the grant deadline afresh on every
// call. Once a replica has seen its grant expire, the rest of the group is
// entitled to fence it out and activate a view without it. If the wall clock
// then steps backwards (an NTP step, a VM resumed from a snapshot), the same
// expired grant becomes valid again and the replica serves reads from a view
// that may already be superseded.
//
// Bounded clock skew is a stated assumption, so this is hardening: a grant
// that has been observed expired must stay expired until a later grant
// arrives.
func TestReviewH6_ExpiredGrantStaysExpiredWhenClockStepsBack(t *testing.T) {
	f := newFixture(t, "a")
	r := f.nodes["a"]
	requireResult(t, r, Request{Key: "k", ID: 1}, Result{})
	f.now = f.v.View.CzarLeaseUntilTm.Add(time.Second)
	if _, _, err := r.Try(Request{Key: "k", ID: 2}); !errors.Is(err, ErrUnavailable) {
		t.Fatalf("setup: replica should be closed after its grant expired, got %v", err)
	}
	f.now = f.v.View.CzarLeaseUntilTm.Add(-time.Second) // wall clock steps back two seconds
	if _, done, err := r.Try(Request{Key: "k", ID: 3}); done || !errors.Is(err, ErrUnavailable) {
		t.Fatalf("a grant already observed as expired served again after the clock stepped back: done=%t err=%v", done, err)
	}
	// A genuinely newer grant still reopens the replica.
	g := f.v.View
	g.CzarLeaseUntilTm = f.now.Add(time.Hour)
	r.Renew(tube.OperatingLeaseRenewal{Vers: g, Until: g.CzarLeaseUntilTm})
	requireResult(t, r, Request{Key: "k", ID: 4}, Result{})
}

// H1, replica level. Read replies and update receipts were parked in one map
// keyed by ID alone. A read presenting the ID of an update whose receipt was
// never collected got that receipt back as its answer: the value from before
// the update, on a replica that is Valid at the value after it. Service.Do no
// longer lets a caller choose a read's handle, but Replica.Try is exported
// and takes the ID as given, so the two kinds must not share a namespace.
func TestReviewH1_ReadNeverCollectsAnUpdateReceipt(t *testing.T) {
	r := newFixture(t, "a").nodes["a"]
	first := Request{Key: "k", ID: 1, Kind: Put, Write: Bytes("old")}
	r.Try(first)
	r.Tick()
	requireResult(t, r, first, Result{})

	// The update commits; its caller never comes back for the receipt.
	if _, done, err := r.Try(Request{Key: "k", ID: 7, Kind: Put, Write: Bytes("new")}); done || err != nil {
		t.Fatal(done, err)
	}
	r.Tick()

	got, done, err := r.Try(Request{Key: "k", ID: 7, Kind: Read})
	if err != nil || !done {
		t.Fatalf("read on a Valid replica: done=%t err=%v", done, err)
	}
	if got.Before == nil || string(got.Before.Value) != "new" {
		t.Fatalf("a read with the ID of an uncollected update returned that update's receipt (%q) instead of the current value", got.Before.Value)
	}
	// And the other direction: a parked read reply is not an update's receipt.
	f := newFixture(t, "a", "b", "c")
	a, b, c := f.nodes["a"], f.nodes["b"], f.nodes["c"]
	b.Try(Request{Key: "k", ID: 1, Kind: Put, Write: Bytes("v1")})
	inv := b.Tick()
	a.Deliver(packetTo(t, inv, "a", Invalidate))
	if _, done, _ := a.Try(Request{Key: "k", ID: 9, Kind: Read}); done {
		t.Fatal("setup: the read should queue while a is Invalid")
	}
	a.Deliver(packetTo(t, c.Deliver(packetTo(t, inv, "c", Invalidate)), "a", Acknowledge)) // a validates and parks the read reply
	if !a.cells["k"].valid {
		t.Fatal("setup: a should be Valid")
	}
	base := uint64(1)
	if _, done, err := a.try(Request{Key: "k", ID: 9, Kind: Put, Write: Bytes("v2")}, &base); done {
		t.Fatalf("an update with the ID of a parked read reply was answered with that reply (err=%v)", err)
	}
}

// H11. Hermes keeps its recovery state in Raft: at every view change one
// replica writes the state of every key, as one value, to a Tube table, and
// every replica reads it back. Raft is for membership only. A data plane may
// take the membership upcalls and operating grants from its RMember and must
// not read or write a Tube key. ZeusDB had the same defect and has been
// converted (Z8 in ../zeusdb/REVIEW.md); this test is red until Hermes is.
func TestReviewH11_HermesCallsNoTubeKeyOperation(t *testing.T) {
	forbidden := map[string]bool{
		"Read": true, "Write": true, "CAS": true, "ReadKeyRange": true, "DeleteKey": true, "ShowKeys": true,
		"MakeTable": true, "DeleteTable": true, "RenameTable": true, "CreateNewSession": true,
		"GetPeerListFrom": true, "HelperFindLeader": true,
	}
	fset := token.NewFileSet()
	pkgs, err := parser.ParseDir(fset, ".", func(f os.FileInfo) bool { return !strings.HasSuffix(f.Name(), "_test.go") }, 0)
	if err != nil {
		t.Fatal(err)
	}
	files := 0
	for _, pkg := range pkgs {
		for name, file := range pkg.Files {
			files++
			ast.Inspect(file, func(n ast.Node) bool {
				call, ok := n.(*ast.CallExpr)
				if !ok {
					return true
				}
				sel, ok := call.Fun.(*ast.SelectorExpr)
				if !ok || !forbidden[sel.Sel.Name] {
					return true
				}
				if pkg, ok := sel.X.(*ast.Ident); ok && pkg.Name == "rand" {
					return true // crypto/rand.Read
				}
				t.Errorf("%s: %s calls %s, a Tube key operation; Hermes must use Raft for membership only",
					name, fset.Position(call.Pos()), sel.Sel.Name)
				return true
			})
		}
	}
	if files < 5 {
		t.Fatalf("looked at %d source files; the package was not found", files)
	}
}
