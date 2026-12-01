package hermes

import (
	"bytes"
	"context"
	"errors"
	"math"
	"slices"
	"testing"
	"time"

	"github.com/glycerine/rpc25519/tube"
)

type fixture struct {
	now   time.Time
	v     Roster
	nodes map[string]*Replica
}

func newFixture(t testing.TB, ids ...string) *fixture {
	t.Helper()
	f := &fixture{now: time.Unix(100, 0), nodes: map[string]*Replica{}}
	f.v = Roster{View: tube.RMVersionTuple{CzarLeaseEpoch: 1, WithinCzarVersion: 1, CzarLeaseUntilTm: f.now.Add(time.Minute)},
		Members: map[string]string{}, Routes: map[string]string{}, Tenure: map[string]Tenure{}}
	for _, id := range ids {
		f.v.Members[id] = id
		// As members of a long-standing roster have: in it since its start.
		f.v.Tenure[id] = Tenure{Epoch: 1}
	}
	for _, id := range ids {
		r, err := NewReplica(id, 0, func() time.Time { return f.now })
		if err != nil {
			t.Fatal(err)
		}
		r.Observe(f.v)
		r.Renew(tube.OperatingLeaseRenewal{Vers: f.v.View, Until: f.v.View.CzarLeaseUntilTm})
		if err := r.install(Checkpoint{Roster: f.v}); err != nil {
			t.Fatal("genesis")
		}
		f.nodes[id] = r
	}
	return f
}

// later is a view after f.v of the given members, each named after its id
// and each with the standing f.v gives it (none, for a newcomer).
func (f *fixture) later(ids ...string) Roster {
	v := Roster{View: f.v.View, Members: map[string]string{}, Routes: map[string]string{}, Tenure: map[string]Tenure{}}
	v.View.WithinCzarVersion++
	for _, id := range ids {
		v.Members[id] = id
		if t, ok := f.v.Tenure[id]; ok {
			v.Tenure[id] = t
		}
	}
	return v
}

// net reaches the fixture's replicas the way from's circuits would. The
// members listed as down do not answer.
func (f *fixture) net(from string, down ...string) recovery {
	reach := func(id string) *Replica {
		if slices.Contains(down, id) {
			return nil
		}
		return f.nodes[id]
	}
	return recovery{
		ask: func(_ context.Context, id, _ string, view tube.RMVersionTuple, keys []string) (Report, error) {
			if r := reach(id); r != nil {
				if rep, ok := r.report(from, ReportRequest{View: view, Keys: keys}); ok {
					return rep, nil
				}
			}
			return Report{}, ErrUnavailable
		},
		pull: func(_ context.Context, id, _ string, view tube.RMVersionTuple) (map[string]*KeyState, error) {
			r := reach(id)
			if r == nil {
				return nil, ErrUnavailable
			}
			return copyImage(view, func(q ImageRequest) (ImagePage, error) {
				if page, ok := r.page(from, q); ok {
					return page, nil
				}
				return ImagePage{}, ErrUnavailable
			})
		},
	}
}

// accepted returns the states a replica holds, as a view change would take
// them from it.
func accepted(r *Replica) map[string]*KeyState {
	r.mu.Lock()
	defer r.mu.Unlock()
	keys := map[string]*KeyState{}
	for key, c := range r.cells {
		if c.state.Revision != 0 {
			keys[key] = c.state.clone()
		}
	}
	return keys
}

// lease gives r an operating grant for v that is good for a minute.
func (f *fixture) lease(r *Replica, v Roster) {
	g := v.View
	g.CzarLeaseUntilTm = f.now.Add(time.Minute)
	r.Renew(tube.OperatingLeaseRenewal{Vers: g, Until: g.CzarLeaseUntilTm})
}

func packetTo(t testing.TB, ms []Message, id string, k MessageKind) Message {
	t.Helper()
	for _, m := range ms {
		if m.To == id && m.Kind == k {
			return m
		}
	}
	t.Fatalf("missing packet to %s of kind %d in %+v", id, k, ms)
	return Message{}
}

// Existing protocol scenarios specify expected bytes before the origin's HLC is known.
func resultMatches(key string, got, want Result) bool {
	if got.Swapped != want.Swapped || got.Before == nil || want.Before == nil {
		return got.Swapped == want.Swapped && got.Before == want.Before
	}
	v, w := got.Before, want.Before
	return v.Key == key && v.Hlc > 0 && (w.Hlc == 0 || v.Hlc == w.Hlc) &&
		v.Vtyp == w.Vtyp && bytes.Equal(v.Value, w.Value)
}

func requireResult(t testing.TB, r *Replica, q Request, want Result) {
	t.Helper()
	got, done, err := r.Try(q)
	if err != nil || !done || !resultMatches(q.Key, got, want) {
		t.Fatalf("%s request %+v = %+v, %t, %v; want %+v", r.id, q, got, done, err, want)
	}
}

func TestO3ContendingReadBeforeCoordinatorCommit(t *testing.T) {
	f := newFixture(t, "a", "b", "c")
	a, b, c := f.nodes["a"], f.nodes["b"], f.nodes["c"]
	win := Request{Key: "k", ID: 4, Kind: CAS, Write: Bytes("won")}
	b.Try(win)
	invs := b.Tick()
	loser := Request{Key: "k", ID: 3, Kind: CAS, Write: Bytes("lost")}
	a.Try(loser)
	old := a.Tick()
	// The lower sibling can collect C's vote but never B's.
	c.Deliver(packetTo(t, old, "c", Invalidate))
	read := Request{Key: "k", ID: 9}
	if _, done, _ := c.Try(read); done {
		t.Fatal("Invalid follower returned old data")
	}
	c.Deliver(packetTo(t, invs, "c", Invalidate))
	acks := a.Deliver(packetTo(t, invs, "a", Invalidate))
	c.Deliver(packetTo(t, acks, "c", Acknowledge))
	requireResult(t, c, read, Result{Before: Bytes("won")})
	if _, done, _ := b.Try(win); done {
		t.Fatal("O3 test accidentally delivered the coordinator certificate")
	}
	// C can also start another local RMW before any VAL arrives.
	c.Try(Request{Key: "k", ID: 10, Kind: CAS, Expect: Bytes("won"), Write: Bytes("next")})
	next := packetTo(t, c.Tick(), "a", Invalidate)
	if next.Tag.Round != 2 {
		t.Fatal(next)
	}
}

func TestEarlyVotesDoNotValidateMissingPayload(t *testing.T) {
	f := newFixture(t, "a", "b", "c", "d")
	a, c := f.nodes["a"], f.nodes["c"]
	q := Request{Key: "k", ID: 1, Kind: Put, Write: Bytes("new")}
	a.Try(q)
	msgs := a.Tick()
	bVote := packetTo(t, f.nodes["b"].Deliver(packetTo(t, msgs, "b", Invalidate)), "c", Acknowledge)
	c.Deliver(bVote)
	c.Deliver(bVote)
	requireResult(t, c, Request{Key: "k", ID: 2}, Result{})
	m := packetTo(t, msgs, "c", Invalidate)
	c.Deliver(m)
	if _, done, _ := c.Try(Request{Key: "k", ID: 3}); done {
		t.Fatal("duplicate voter counted")
	}
	stale := bVote
	stale.From = "d"
	stale.View.CzarLeaseEpoch--
	c.Deliver(stale)
	stale.View = m.View
	stale.From = "stranger"
	c.Deliver(stale)
	if _, done, _ := c.Try(Request{Key: "k", ID: 4}); done {
		t.Fatal("stale or foreign vote counted")
	}
	c.Deliver(packetTo(t, f.nodes["d"].Deliver(packetTo(t, msgs, "d", Invalidate)), "c", Acknowledge))
	requireResult(t, c, q, Result{})
	m.State.Value.Value[0] = 'X'
	c.Deliver(m)
	requireResult(t, c, Request{Key: "k", ID: 5}, Result{Before: Bytes("new")})
	if !bytes.Equal(a.cell("k").state.Value.Value, []byte("new")) {
		t.Fatal("outbound INV aliased the origin's record")
	}
}

func TestSingleMemberReceiptsAndLeaseBinding(t *testing.T) {
	f := newFixture(t, "a")
	r := f.nodes["a"]
	q := Request{ID: 1, Kind: CAS, Write: Bytes("")}
	r.Try(q)
	r.Tick()
	requireResult(t, r, q, Result{Swapped: true})
	fail := Request{ID: 2, Kind: CAS, Write: Bytes("bad")}
	r.Try(fail)
	r.Tick()
	requireResult(t, r, fail, Result{Before: Bytes("")})
	f.now = f.v.View.CzarLeaseUntilTm
	if _, _, err := r.Try(q); !errors.Is(err, ErrUnavailable) {
		t.Fatal("served at expiry")
	}
	next := f.v
	next.View.WithinCzarVersion++
	next.View.CzarLeaseUntilTm = f.now.Add(time.Minute)
	r.Renew(tube.OperatingLeaseRenewal{Vers: next.View, Until: next.View.CzarLeaseUntilTm})
	if _, _, err := r.Try(q); !errors.Is(err, ErrUnavailable) {
		t.Fatal("future grant revived old view")
	}
	r.Observe(next)
	if _, _, err := r.Try(q); !errors.Is(err, ErrUnavailable) {
		t.Fatal("new member served before transfer")
	}
	held := accepted(r)
	if held[""] == nil || held[""].Revision != 2 {
		t.Fatal(held)
	}
	if err := r.install(Checkpoint{next, held}); err != nil {
		t.Fatal("install")
	}
	r.Observe(f.v)
	r.Renew(tube.OperatingLeaseRenewal{Vers: f.v.View, Until: f.now.Add(time.Hour)})
	requireResult(t, r, fail, Result{Before: Bytes("")})
	if err := r.install(Checkpoint{Roster: next}); err == nil {
		t.Fatal("duplicate installation erased data")
	}
}

func TestDelayedVALAndStaleInv(t *testing.T) {
	f := newFixture(t, "a", "b", "c")
	a, b, c := f.nodes["a"], f.nodes["b"], f.nodes["c"]
	a.Try(Request{ID: 1, Kind: Put, Write: Bytes("a")})
	inv := a.Tick()
	bv := b.Deliver(packetTo(t, inv, "b", Invalidate))
	cv := c.Deliver(packetTo(t, inv, "c", Invalidate))
	a.Deliver(packetTo(t, bv, "a", Acknowledge))
	val := packetTo(t, a.Deliver(packetTo(t, cv, "a", Acknowledge)), "c", Validate)
	a.Try(Request{ID: 2, Kind: Put, Write: Bytes("b")})
	newer := a.Tick()
	c.Deliver(packetTo(t, newer, "c", Invalidate))
	c.Deliver(val)
	if _, done, _ := c.Try(Request{ID: 3}); done {
		t.Fatal("old VAL reopened a newer invalidation")
	}
	feedback := c.Deliver(packetTo(t, inv, "c", Invalidate))
	if got := packetTo(t, feedback, "a", Invalidate); got.Tag != newer[0].Tag {
		t.Fatal(got)
	}
}

func TestInputBoundaries(t *testing.T) {
	f := newFixture(t, "a")
	r := f.nodes["a"]
	if _, _, err := r.Try(Request{Kind: 99}); err == nil {
		t.Fatal("unknown operation")
	}
	if _, _, err := r.Try(Request{Key: "target", Write: &Value{Key: "other"}}); err == nil {
		t.Fatal("mismatched record key")
	}
	q := Request{ID: 10, Kind: Put, Write: Bytes("x")}
	r.Try(q)
	q.Write = Bytes("y")
	if _, _, err := r.Try(q); err == nil {
		t.Fatal("changed pending command")
	}
	r.cells[""].tag = Tag{math.MaxUint64, "a"}
	if ms := r.Tick(); len(ms) != 0 || r.cells[""].tag.Round != math.MaxUint64 {
		t.Fatal("tag wrapped")
	}
	if err := r.install(Checkpoint{Roster: Roster{View: f.v.View, Members: map[string]string{"other": "a"}}}); err == nil {
		t.Fatal("roster mismatch")
	}
}

func TestCompletedReadsReleaseReplies(t *testing.T) {
	r := newFixture(t, "a").nodes["a"]
	for id := range uint64(512) {
		requireResult(t, r, Request{Key: "k", ID: id}, Result{})
	}
	if n := len(r.cell("k").reads); n != 0 {
		t.Fatalf("retained %d completed read replies", n)
	}
}

func TestRecordVersionAndOwnership(t *testing.T) {
	r := newFixture(t, "a").nodes["a"]
	perform := func(q Request) Result {
		t.Helper()
		got, done, err := r.Try(q)
		if err == nil && !done {
			r.Tick()
			got, done, err = r.Try(q)
		}
		if err != nil || !done {
			t.Fatalf("request %d incomplete: %v", q.ID, err)
		}
		return got
	}
	read := func(id uint64) *Value { return perform(Request{Key: "k", ID: id}).Before }
	future := tube.HLC(time.Now().Add(time.Hour).UnixNano())
	put := Request{Key: "k", ID: 1, Kind: Put, Write: &Value{Key: "k", Value: []byte{0, 0xff}, Hlc: future, Vtyp: 42}}
	original := put.clone()
	if _, done, err := r.Try(put); err != nil || done {
		t.Fatalf("initial admission: %t %v", done, err)
	}
	put.Write.Value[0], put.Write.Vtyp = 7, 8
	r.Tick()
	first := read(2)
	if first == nil || first.Hlc <= future || first.Key != "k" || first.Vtyp != 42 || !bytes.Equal(first.Value, []byte{0, 0xff}) {
		t.Fatalf("stored record %+v", first)
	}
	baseline := first.clone()
	first.Value[0], first.Vtyp = 99, 100
	if !baseline.Equal(read(2)) || !baseline.Equal(read(3)) {
		t.Fatal("reading a record exposed mutable replica data")
	}

	replace := Request{Key: "k", ID: 4, Kind: CAS, Expect: baseline, Write: original.Write}
	out := perform(replace)
	second := read(5)
	if !out.Swapped || !baseline.Equal(out.Before) || second.Hlc <= baseline.Hlc {
		t.Fatal("a same-byte CAS did not install a newer version")
	}
	out.Before.Value[0]++
	if retry := perform(replace); !retry.Swapped || !baseline.Equal(retry.Before) {
		t.Fatal("retry lost its original receipt")
	}
	if stale := perform(Request{Key: "k", ID: 14, Kind: CAShlc, Expect: baseline, Write: nil}); stale.Swapped || !second.Equal(stale.Before) {
		t.Fatal("CAShlc accepted the read from before the identical rewrite")
	}
	replace.ID = 6
	if stale := perform(replace); !stale.Swapped || !second.Equal(stale.Before) {
		t.Fatal("an intervening same-byte write prevented CAS with the original read")
	}
	third := read(7)
	replace.ID = 8
	replace.Expect = third.clone()
	replace.Expect.Key = "another key"
	replace.Expect.Hlc = math.MaxInt64
	replace.Write = &Value{Value: []byte{0xff}, Vtyp: 24}
	if typed := perform(replace); !typed.Swapped || !third.Equal(typed.Before) {
		t.Fatal("CAS rejected matching bytes and type")
	}
	current := read(9)
	if !bytes.Equal(current.Value, replace.Write.Value) || current.Vtyp != 24 || current.Hlc <= third.Hlc {
		t.Fatalf("CAS installed %+v", current)
	}
	replace.ID = 10
	replace.Expect = current.clone()
	replace.Expect.Value[0] ^= 1
	if mismatch := perform(replace); mismatch.Swapped || !current.Equal(mismatch.Before) || !current.Equal(read(11)) {
		t.Fatal("CAS with different bytes changed the record")
	}
	add := Request{Key: "k", ID: 12, Kind: FetchAdd, Write: &Value{Value: []byte{1}, Vtyp: 8}}
	if !current.Equal(perform(add).Before) {
		t.Fatal("increment lost the prior record")
	}
	sum := read(13)
	if sum.Hlc <= current.Hlc || sum.Vtyp != 24 || !bytes.Equal(sum.Value, []byte{1, 0}) {
		t.Fatalf("increment produced %+v", sum)
	}
}

// A view change waits out the previous view's lease, and then starts from
// what a survivor accepted. A write the survivor had accepted is kept even
// though its coordinator is gone; one that never reached the survivor is
// not, and was never acknowledged.
func TestViewChangeWaitsForTheFenceAndKeepsWhatSurvivorsAccepted(t *testing.T) {
	for _, reached := range []bool{false, true} {
		f := newFixture(t, "a", "b")
		a, b := f.nodes["a"], f.nodes["b"]
		q := Request{Key: "k", ID: 1, Kind: Put, Write: Bytes("pending")}
		a.Try(q)
		inv := a.Tick()
		if reached {
			b.Deliver(packetTo(t, inv, "b", Invalidate))
		}
		next := f.later("b")
		b.Observe(next)
		a.Observe(next)
		ctx := context.Background()
		if err := b.reconcile(ctx, f.net("b")); err != nil || b.data.View.VersionEqual(&next.View) {
			t.Fatal("installed before the previous view's lease ran out", err)
		}
		f.now = next.View.CzarLeaseUntilTm
		if err := b.reconcile(ctx, f.net("b")); err != nil || !b.data.View.VersionEqual(&next.View) {
			t.Fatal(err)
		}
		c := b.cells["k"]
		switch {
		case reached && (c == nil || c.state.ID != q.ID || c.state.Clock == 0 || !bytes.Equal(c.state.Value.Value, q.Write.Value)):
			t.Fatal("the new view lost a write its only member had accepted", c)
		case reached && !c.valid:
			t.Fatal("a recovered state is not readable in the new view")
		case !reached && c != nil && c.state.Revision != 0:
			t.Fatal("the new view holds a write its only member never accepted", c.state)
		}
	}
}

func TestO3QueuedWriterStartsOnLastPeerACK(t *testing.T) {
	f := newFixture(t, "a", "b", "c")
	a, b, c := f.nodes["a"], f.nodes["b"], f.nodes["c"]
	a.Try(Request{ID: 1, Kind: Put, Write: Bytes("first")})
	inv := a.Tick()
	c.Deliver(packetTo(t, inv, "c", Invalidate))
	second := Request{ID: 2, Kind: CAS, Expect: Bytes("first"), Write: Bytes("second")}
	if _, done, _ := c.Try(second); done {
		t.Fatal("premature RMW")
	}
	votes := b.Deliver(packetTo(t, inv, "b", Invalidate))
	next := packetTo(t, c.Deliver(packetTo(t, votes, "c", Acknowledge)), "a", Invalidate)
	if next.Tag != (Tag{2, "c"}) || next.State.Revision != 2 || next.State.ID != second.ID {
		t.Fatal(next)
	}
}

func TestLostFetchAddReplyIsIdempotentAfterHandoff(t *testing.T) {
	f := newFixture(t, "a")
	a := f.nodes["a"]
	first := Request{ID: 1, Kind: FetchAdd, Write: Bytes("\xff")}
	second := Request{ID: 2, Kind: FetchAdd, Write: Bytes("\x01")}
	a.Try(first)
	a.Tick()
	a.Try(second)
	a.Tick()
	requireResult(t, a, second, Result{Before: Bytes("\xff")})
	next := copyRoster(f.v)
	next.View.CzarLeaseEpoch++
	a.Observe(next)
	f.now = next.View.CzarLeaseUntilTm
	if err := a.reconcile(context.Background(), f.net("a")); err != nil {
		t.Fatal(err)
	}
	f.lease(a, next)
	requireResult(t, a, second, Result{Before: Bytes("\xff")})
	requireResult(t, a, Request{ID: 3}, Result{Before: Bytes("\x01\x00")})
}

// A replica that holds nothing cannot start a tablespace that exists, even
// when the membership service vouches for its node: only the founder starts
// a tablespace empty. It stays closed and says why.
func TestEmptyReplicaCannotStartAnExistingTablespace(t *testing.T) {
	f := newFixture(t, "a", "b")
	r, _ := NewReplica("fresh", 0, func() time.Time { return f.now })
	f.nodes["fresh"] = r
	next := f.later("fresh")
	next.Members["fresh"] = "a"
	next.Tenure["fresh"] = Tenure{Epoch: 1}
	r.Observe(next)
	f.now = next.View.CzarLeaseUntilTm.Add(time.Second)
	if err := r.reconcile(context.Background(), f.net("fresh")); !errors.Is(err, errNoCurrentReplica) {
		t.Fatal("an empty incarnation opened the tablespace", err)
	}
	if r.data != nil {
		t.Fatal("a failed view change installed a view")
	}
	// The founder of a tablespace does start it empty.
	next.Tenure["fresh"] = Tenure{Epoch: 1, Founder: true}
	founder, _ := NewReplica("fresh", 0, func() time.Time { return f.now })
	f.nodes["fresh"] = founder
	founder.Observe(next)
	if err := founder.reconcile(context.Background(), f.net("fresh")); err != nil || founder.data == nil {
		t.Fatal("the founder did not start its tablespace", err)
	}
}

// A member that never installed the view it was listed in holds nothing.
// Alone, it stays closed. Beside a member that holds the data, it is given
// the data.
func TestMemberThatHoldsNothingIsGivenTheImage(t *testing.T) {
	f := newFixture(t, "a")
	a := f.nodes["a"]
	a.Try(Request{Key: "x", ID: 1, Kind: Put, Write: Bytes("survived")})
	a.Tick()
	shadow, _ := NewReplica("b", 0, func() time.Time { return f.now })
	f.nodes["b"] = shadow

	alone := f.later("b")
	alone.Tenure["b"] = Tenure{Epoch: 1, Version: alone.View.WithinCzarVersion}
	shadow.Observe(alone)
	f.now = alone.View.CzarLeaseUntilTm.Add(time.Second)
	if err := shadow.reconcile(context.Background(), f.net("b")); !errors.Is(err, errNoCurrentReplica) || shadow.data != nil {
		t.Fatal("a member that holds nothing opened the tablespace on its own", err)
	}

	both := f.later("a", "b")
	both.View.WithinCzarVersion++
	both.Tenure["b"] = Tenure{Epoch: 1, Version: alone.View.WithinCzarVersion}
	a.Observe(both)
	shadow.Observe(both)
	f.now = both.View.CzarLeaseUntilTm.Add(time.Second)
	ctx := context.Background()
	// b has to wait for a member that has installed the view.
	if err := shadow.reconcile(ctx, f.net("b")); err == nil || shadow.data != nil {
		t.Fatal("a member that holds nothing installed a view before anyone could give it the image", err)
	}
	if err := a.reconcile(ctx, f.net("a")); err != nil || !a.data.View.VersionEqual(&both.View) {
		t.Fatal(err)
	}
	if err := shadow.reconcile(ctx, f.net("b")); err != nil || shadow.data == nil {
		t.Fatal(err)
	}
	c := shadow.cells["x"]
	if c == nil || !bytes.Equal(c.state.Value.Value, []byte("survived")) || c.state.ID != 1 {
		t.Fatal("the image given to the new member lacks the data", c)
	}
}

func TestMembershipTupleAndIdentityValidation(t *testing.T) {
	for _, bad := range []*tube.PingReply{nil, {}, {Vers: &tube.RMVersionTuple{}}} {
		if _, err := roster(bad); err == nil {
			t.Fatal("accepted incomplete membership", bad)
		}
	}
	f := newFixture(t, "a", "b")
	b := f.nodes["b"]
	b.granted.Until = f.now.Add(time.Second)
	newGrant := f.v.View
	newGrant.LeaseUpdateCounter++
	newGrant.CzarLeaseUntilTm = f.now.Add(2 * time.Minute)
	b.Renew(tube.OperatingLeaseRenewal{Vers: newGrant, Until: f.now.Add(time.Minute)})
	f.now = f.now.Add(2 * time.Second)
	requireResult(t, b, Request{ID: 3}, Result{})
}

func TestCoordinatorCrashCuts(t *testing.T) {
	for cut := 0; cut <= 5; cut++ {
		t.Run(string(rune('0'+cut)), func(t *testing.T) {
			f := newFixture(t, "a", "b", "c")
			a, b, c := f.nodes["a"], f.nodes["b"], f.nodes["c"]
			q := Request{Key: "x", ID: 8, Kind: FetchAdd, Write: Bytes("\x01")}
			a.Try(q)
			inv := a.Tick()
			var bv, cv []Message
			if cut >= 1 {
				bv = b.Deliver(packetTo(t, inv, "b", Invalidate))
			}
			if cut >= 2 {
				cv = c.Deliver(packetTo(t, inv, "c", Invalidate))
			}
			if cut >= 3 {
				b.Deliver(packetTo(t, cv, "b", Acknowledge))
				requireResult(t, b, q, Result{})
			}
			if cut >= 4 {
				a.Deliver(packetTo(t, bv, "a", Acknowledge))
				val := a.Deliver(packetTo(t, cv, "a", Acknowledge))
				if cut >= 5 {
					c.Deliver(packetTo(t, val, "c", Validate))
				}
			}
			next := f.later("b", "c")
			b.Observe(next)
			c.Observe(next)
			f.now = next.View.CzarLeaseUntilTm
			for _, r := range []*Replica{b, c} {
				if err := r.reconcile(context.Background(), f.net(r.id, "a")); err != nil {
					t.Fatal(err)
				}
				f.lease(r, next)
			}
			// However far the write got, the survivors agree on the key.
			if bs, cs := b.cells[q.Key], c.cells[q.Key]; (bs == nil) != (cs == nil) || bs != nil && !sameState(&bs.state, &cs.state) {
				t.Fatalf("the survivors start the view with different states: %+v, %+v", bs, cs)
			}
			// Simulate a lost client response, then try the same ID at C.
			// Packets emitted by A before the crash remain deliverable.
			b.Deliver(packetTo(t, inv, "b", Invalidate))
			c.Try(q)
			queue := c.Tick()
			for len(queue) > 0 {
				m := queue[0]
				queue = queue[1:]
				queue = append(queue, f.nodes[m.To].Deliver(m)...)
			}
			requireResult(t, c, q, Result{})
			requireResult(t, b, Request{Key: "x", ID: 9}, Result{Before: Bytes("\x01")})
		})
	}
}
