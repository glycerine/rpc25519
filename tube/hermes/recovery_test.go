package hermes

// View changes without Raft. Hermes reads and writes nothing in Tube; a new
// view's members agree on its starting image from what they hold themselves.
//
//	go test -count=1 -run '^TestRecovery' .

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/glycerine/rpc25519/tube"
)

// storedFixture is newFixture with an in-memory store under each replica.
func storedFixture(t *testing.T, ids ...string) *fixture {
	t.Helper()
	f := &fixture{now: time.Unix(100, 0), nodes: map[string]*Replica{}}
	f.v = Roster{View: tube.RMVersionTuple{CzarLeaseEpoch: 1, WithinCzarVersion: 1, CzarLeaseUntilTm: f.now.Add(time.Minute)},
		Members: map[string]string{}, Routes: map[string]string{}, Tenure: map[string]Tenure{}}
	for _, id := range ids {
		f.v.Members[id] = id
		f.v.Tenure[id] = Tenure{Epoch: 1}
	}
	for _, id := range ids {
		r := f.stored(t, id)
		r.Observe(f.v)
		r.Renew(tube.OperatingLeaseRenewal{Vers: f.v.View, Until: f.v.View.CzarLeaseUntilTm})
		if err := r.install(Checkpoint{Roster: f.v}); err != nil {
			t.Fatal(err)
		}
	}
	return f
}

// stored adds a replica with an empty in-memory store to the fixture.
func (f *fixture) stored(t *testing.T, id string) *Replica {
	t.Helper()
	r, err := NewReplica(id, 0, func() time.Time { return f.now })
	if err == nil {
		err = r.openStore("hermes-recovery-"+id, "cluster", "table", true)
	}
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(r.stop)
	f.nodes[id] = r
	return r
}

// settle runs the protocol among the given replicas until nothing is in
// flight.
func (f *fixture) settle(t *testing.T, start []Message, ids ...string) {
	t.Helper()
	queue := start
	for i := 0; len(queue) > 0; i++ {
		if i > 10000 {
			t.Fatal("the protocol did not settle")
		}
		m := queue[0]
		queue = queue[1:]
		for _, id := range ids {
			if m.To == id {
				queue = append(queue, f.nodes[id].Deliver(m)...)
			}
		}
	}
}

// put commits a write among the given replicas.
func (f *fixture) put(t *testing.T, at string, id uint64, key, value string, among ...string) {
	t.Helper()
	q := Request{Key: key, ID: id, Kind: Put, Write: Bytes(value)}
	r := f.nodes[at]
	if _, _, err := r.Try(q); err != nil {
		t.Fatal(err)
	}
	f.settle(t, r.Tick(), among...)
	if got, done, err := r.Try(q); err != nil || !done {
		t.Fatalf("write %q=%q at %s did not commit: %+v, %v", key, value, at, got, err)
	}
}

func (f *fixture) holds(t *testing.T, id string, want map[string]string) {
	t.Helper()
	got := accepted(f.nodes[id])
	for key, state := range got {
		if state.Value == nil {
			delete(got, key) // a deleted key keeps its clock and receipt
		}
	}
	if len(got) != len(want) {
		t.Fatalf("%s holds %d keys, want %d: %v", id, len(got), len(want), got)
	}
	for key, value := range want {
		if got[key] == nil || string(got[key].Value.Value) != value {
			t.Fatalf("%s holds %q=%v, want %q", id, key, got[key], value)
		}
	}
	// The store agrees with memory.
	if r := f.nodes[id]; r.disk != nil {
		for key, value := range want {
			onDisk, err := r.disk.read(key, got[key].Value)
			if err != nil || string(onDisk.Value) != value {
				t.Fatalf("%s has %q=%v on disk, want %q: %v", id, key, onDisk, value, err)
			}
		}
	}
}

// counting wraps a recovery and counts the image copies it starts.
func counting(net recovery, copies *int) recovery {
	pull := net.pull
	net.pull = func(ctx context.Context, id, addr string, view tube.RMVersionTuple) (map[string]*KeyState, error) {
		image, err := pull(ctx, id, addr, view)
		if err == nil {
			*copies++
		}
		return image, err
	}
	return net
}

// A member fails with writes in flight. The survivors hold different
// accepted states for the keys those writes touched, and the same state for
// every other key. They take the accepted state of one of them, chosen from
// their reports, and each changes only the keys on which it differs: no
// image is copied, and no key is written that was already in place.
func TestRecovery_SurvivorsTakeTheDonorsStateForTheKeysTheyDifferOn(t *testing.T) {
	f := storedFixture(t, "a", "b", "c")
	a, b, c := f.nodes["a"], f.nodes["b"], f.nodes["c"]
	for i := range 50 {
		f.put(t, "a", uint64(i+1), fmt.Sprintf("old-%02d", i), "committed", "a", "b", "c")
	}
	// a proposes x; b accepts it and c does not. c proposes y; only c has it.
	x := Request{Key: "x", ID: 100, Kind: Put, Write: Bytes("from a")}
	a.Try(x)
	b.Deliver(packetTo(t, a.Tick(), "b", Invalidate))
	y := Request{Key: "y", ID: 101, Kind: Put, Write: Bytes("from c")}
	c.Try(y)
	c.Tick()

	next := f.later("b", "c")
	b.Observe(next)
	c.Observe(next)
	f.now = next.View.CzarLeaseUntilTm
	copies := 0
	for _, r := range []*Replica{c, b} { // either order
		if err := r.reconcile(context.Background(), counting(f.net(r.id, "a"), &copies)); err != nil {
			t.Fatal(r.id, err)
		}
		f.lease(r, next)
	}
	want := map[string]string{"x": "from a"}
	for i := range 50 {
		want[fmt.Sprintf("old-%02d", i)] = "committed"
	}
	f.holds(t, "b", want)
	f.holds(t, "c", want)
	if copies != 0 {
		t.Fatalf("survivors that hold the previous view copied the image %d times", copies)
	}
	// b is the donor and changes nothing. c takes x and gives up y.
	if got := b.disk.lastInstall; got.written != 0 || got.removed != 0 {
		t.Fatalf("the donor wrote %d of its 51 keys and removed %d", got.written, got.removed)
	}
	if got := c.disk.lastInstall; got.written != 1 || got.removed != 1 {
		t.Fatalf("c differed from the donor on two keys and wrote %d, removed %d", got.written, got.removed)
	}
	// What was recovered is ordinary data, with its receipt.
	requireResult(t, b, Request{Key: "x", ID: 200}, Result{Before: Bytes("from a")})
	if got, done, err := c.Try(x); err != nil || !done || got.Before != nil {
		t.Fatalf("the recovered write's receipt at c: %+v, %t, %v", got, done, err)
	}
}

// A process restarted on its predecessor's store does not know which of its
// keys were unvalidated. Beside a member that does, that member is the donor
// and the restarted one is given the image. By itself the restarted one is
// the donor: its accepted state holds every committed write.
func TestRecovery_RestartedStoreIsGivenTheImage(t *testing.T) {
	dir := t.TempDir()
	f := storedFixture(t, "b")
	b := f.nodes["b"]
	first := diskReplica(t, dir, "a-1", &f.now)
	f.nodes["a-1"] = first
	v2 := f.later("a-1", "b")
	v2.Members["a-1"] = "a"
	v2.Tenure["a-1"] = Tenure{Epoch: 1}
	for _, r := range []*Replica{b, first} {
		r.Observe(v2)
	}
	f.now = v2.View.CzarLeaseUntilTm
	for _, r := range []*Replica{b, first} {
		if err := r.reconcile(context.Background(), f.net(r.id)); err != nil {
			t.Fatal(r.id, err)
		}
		f.lease(r, v2)
	}
	f.v = v2
	f.put(t, "b", 1, "k", "committed", "a-1", "b")
	first.stop()

	// The node restarts while its name is still in the roster.
	second := diskReplica(t, dir, "a-2", &f.now)
	f.nodes["a-2"] = second
	v3 := f.later("a-2", "b")
	v3.Members["a-2"] = "a"
	v3.Tenure["a-2"] = Tenure{Epoch: 1}
	b.Observe(v3)
	second.Observe(v3)
	f.now = v3.View.CzarLeaseUntilTm
	copies := 0
	if err := second.reconcile(context.Background(), f.net("a-2")); err == nil {
		t.Fatal("a restarted store installed a view before a member that knows its unvalidated keys had")
	}
	if err := b.reconcile(context.Background(), f.net("b")); err != nil || b.plan.Donor != "b" || !b.plan.Exact {
		t.Fatalf("the member that ran the previous view is not the donor: %+v, %v", b.plan, err)
	}
	if err := second.reconcile(context.Background(), counting(f.net("a-2"), &copies)); err != nil || copies != 1 {
		t.Fatalf("the restarted store was not given the image (copies=%d): %v", copies, err)
	}
	f.holds(t, "a-2", map[string]string{"k": "committed"})
	// Its store already held that key: nothing was written.
	if got := second.disk.lastInstall; got.written != 0 || got.removed != 0 {
		t.Fatalf("a store that was current wrote %d keys and removed %d", got.written, got.removed)
	}
}

// The hazard that the Raft manifest used to cover. c is dropped; a and b
// commit without it; then a and b are away and c returns beside a new member.
// c holds a view it did install, and data, and nothing tells it that it is
// stale except the membership service: c's tenure starts over when it is
// admitted again. The view stays closed. When a member that holds the later
// commits is in the roster, the view opens from that member's state and c is
// given it.
func TestRecovery_StaleReturnerCannotSeedAView(t *testing.T) {
	f := storedFixture(t, "a", "b", "c")
	a, b, c := f.nodes["a"], f.nodes["b"], f.nodes["c"]
	f.put(t, "a", 1, "k", "1", "a", "b", "c")

	v2 := f.later("a", "b")
	a.Observe(v2)
	b.Observe(v2)
	f.now = v2.View.CzarLeaseUntilTm
	for _, r := range []*Replica{a, b} {
		if err := r.reconcile(context.Background(), f.net(r.id, "c")); err != nil {
			t.Fatal(err)
		}
		f.lease(r, v2)
	}
	f.v = v2
	f.put(t, "a", 2, "k", "2", "a", "b")

	// a and b go away. c is admitted again, with a newcomer.
	d := f.stored(t, "d")
	v3 := f.later("c", "d")
	v3.Tenure["c"] = Tenure{Epoch: 1, Version: v3.View.WithinCzarVersion}
	v3.Tenure["d"] = Tenure{Epoch: 1, Version: v3.View.WithinCzarVersion}
	c.Observe(v3)
	d.Observe(v3)
	f.now = v3.View.CzarLeaseUntilTm
	for _, r := range []*Replica{c, d} {
		if err := r.reconcile(context.Background(), f.net(r.id, "a", "b")); !errors.Is(err, errNoCurrentReplica) {
			t.Fatalf("%s: a view with only a stale store and an empty one: %v", r.id, err)
		}
		if r.data != nil && r.data.View.VersionEqual(&v3.View) {
			t.Fatalf("%s opened a view from a store that missed the previous one", r.id)
		}
	}

	// b comes back. It was in every view since the one it holds.
	v4 := f.later("b", "c", "d")
	v4.View.WithinCzarVersion++
	v4.Tenure["c"], v4.Tenure["d"] = v3.Tenure["c"], v3.Tenure["d"]
	for _, r := range []*Replica{b, c, d} {
		r.Observe(v4)
	}
	f.now = v4.View.CzarLeaseUntilTm
	for _, r := range []*Replica{b, c, d} {
		if err := r.reconcile(context.Background(), f.net(r.id, "a")); err != nil {
			t.Fatal(r.id, err)
		}
		f.lease(r, v4)
	}
	for _, id := range []string{"b", "c", "d"} {
		f.holds(t, id, map[string]string{"k": "2"})
	}
}

// Until every member has installed a view, a later view may be recovered
// without the image this one starts from. So a replica serves nothing in a
// view before it has heard from every other member in it, and it hands out
// its image only while it holds exactly that.
func TestRecovery_NothingIsServedBehindTheBarrier(t *testing.T) {
	f := storedFixture(t, "a")
	a := f.nodes["a"]
	f.put(t, "a", 1, "x", "1", "a")
	b := f.stored(t, "b")
	a.barrier, b.barrier = true, true

	next := f.later("a", "b")
	next.Tenure["b"] = Tenure{Epoch: 1, Version: next.View.WithinCzarVersion}
	a.Observe(next)
	b.Observe(next)
	f.now = next.View.CzarLeaseUntilTm
	if err := a.reconcile(context.Background(), f.net("a")); err != nil {
		t.Fatal(err)
	}
	f.lease(a, next)
	read := Request{Key: "x", ID: 2}
	if _, done, err := a.Try(read); done || !errors.Is(err, ErrUnavailable) {
		t.Fatalf("a served a read before b had installed the view: done=%t err=%v", done, err)
	}
	if _, done, err := a.Try(Request{Key: "x", ID: 3, Kind: Put, Write: Bytes("2")}); done || !errors.Is(err, ErrUnavailable) {
		t.Fatalf("a took a write before b had installed the view: done=%t err=%v", done, err)
	}
	if b.greet("a", next.View) {
		t.Fatal("b said it had installed a view it has not")
	}

	// b is given the image by a, which still holds exactly that.
	if err := b.reconcile(context.Background(), f.net("b")); err != nil {
		t.Fatal(err)
	}
	f.lease(b, next)
	f.holds(t, "b", map[string]string{"x": "1"})
	if !a.greet("b", next.View) || !b.greet("a", next.View) {
		t.Fatal("two members that have installed the view did not say so")
	}
	requireResult(t, a, read, Result{Before: Bytes("1")})
	f.v = next
	f.put(t, "a", 3, "x", "2", "a", "b")
	f.holds(t, "b", map[string]string{"x": "2"})

	// a has moved on from the image; it no longer serves it.
	if _, ok := a.page("b", ImageRequest{View: next.View}); ok {
		t.Fatal("a served the view's starting image after a write in it")
	}
}

// An image is copied a page at a time, so its size is not bounded by what
// one message may carry.
func TestRecovery_ImageIsCopiedInPages(t *testing.T) {
	f := newFixture(t, "a")
	big := strings.Repeat("v", 100<<10)
	want := map[string]string{}
	for i := range 30 { // 3 MiB, more than twice the largest fragment
		key := fmt.Sprintf("key-%02d", i)
		f.put(t, "a", uint64(i+1), key, big, "a")
		want[key] = big
	}
	f.put(t, "a", 99, "", "the empty key is a key", "a")
	want[""] = "the empty key is a key"

	j, _ := NewReplica("j", 0, func() time.Time { return f.now })
	f.nodes["j"] = j
	next := f.later("a", "j")
	next.Tenure["j"] = Tenure{Epoch: 1, Version: next.View.WithinCzarVersion}
	a := f.nodes["a"]
	a.Observe(next)
	j.Observe(next)
	f.now = next.View.CzarLeaseUntilTm
	if err := a.reconcile(context.Background(), f.net("a")); err != nil {
		t.Fatal(err)
	}
	pages := 0
	net := f.net("j")
	net.pull = func(_ context.Context, id, _ string, view tube.RMVersionTuple) (map[string]*KeyState, error) {
		return copyImage(view, func(q ImageRequest) (ImagePage, error) {
			page, ok := f.nodes[id].page("j", q)
			if !ok {
				return ImagePage{}, ErrUnavailable
			}
			b, err := page.MarshalMsg(nil)
			if err != nil || len(b) > 1_200_000 {
				t.Fatalf("a page of %d bytes does not fit in a fragment: %v", len(b), err)
			}
			pages++
			return page, nil
		})
	}
	if err := j.reconcile(context.Background(), net); err != nil {
		t.Fatal(err)
	}
	f.holds(t, "j", want)
	if min := 3 << 20 / imagePageBytes; pages < min {
		t.Fatalf("a 3 MiB image arrived in %d pages; a page holds at most %d bytes", pages, imagePageBytes)
	}
}

// Who is current is decided by tenure alone, and the newest view held by a
// current store is the base. The donor is a function of the reports.
func TestRecovery_BaseAndDonorAreAFunctionOfTheReports(t *testing.T) {
	at := func(version int64) tube.RMVersionTuple {
		return tube.RMVersionTuple{CzarLeaseEpoch: 1, WithinCzarVersion: version}
	}
	held := func(version int64, exact bool) Report { return Report{Held: true, Header: at(version), Exact: exact} }
	since := func(version int64) Tenure { return Tenure{Epoch: 1, Version: version} }
	target := Roster{View: at(9), Members: map[string]string{"a": "a", "b": "b", "c": "c"}}

	// b holds a newer view than a but was admitted after it: a later view
	// may have gone on without b. a's view is the base.
	target.Tenure = map[string]Tenure{"a": since(0), "b": since(6), "c": since(8)}
	plan, err := planView(target, map[string]Report{"a": held(3, true), "b": held(5, true), "c": {}})
	if base := at(3); err != nil || !plan.Base.VersionEqual(&base) || plan.Donor != "a" {
		t.Fatalf("plan %+v, %v; want base view 3 from a", plan, err)
	}
	// Among stores at the base, one that knows its unvalidated keys is the
	// donor before one that does not, whatever their ids.
	target.Tenure = map[string]Tenure{"a": since(0), "b": since(0), "c": since(0)}
	pending := map[string]*KeyState{"k": {Revision: 2, ID: 7}}
	exact := held(5, true)
	exact.Pending = pending
	plan, err = planView(target, map[string]Report{"a": held(5, false), "b": exact, "c": held(5, true)})
	if err != nil || plan.Donor != "b" || !plan.Exact || plan.Patch["k"] == nil {
		t.Fatalf("plan %+v, %v; want donor b with its unvalidated key", plan, err)
	}
	plan, err = planView(target, map[string]Report{"a": held(5, false), "b": held(5, false), "c": held(4, true)})
	if err != nil || plan.Donor != "a" || plan.Exact {
		t.Fatalf("plan %+v, %v; want donor a, which does not know its unvalidated keys", plan, err)
	}
	// Nobody vouched: closed. Founder standing starts an empty tablespace;
	// it does not make a store current.
	target.Tenure = map[string]Tenure{"a": since(4), "b": since(6), "c": {Epoch: 1, Version: 8, Founder: true}}
	if _, err := planView(target, map[string]Report{"a": held(3, true), "b": held(5, true), "c": held(2, true)}); !errors.Is(err, errNoCurrentReplica) {
		t.Fatalf("no vouched store: %v", err)
	}
	// A member that has installed the view settles it for the others.
	chosen := Plan{Base: at(5), Donor: "q"}
	plan, err = planView(target, map[string]Report{"a": held(3, true), "b": {Installed: true, Plan: chosen}, "c": {}})
	if err != nil || plan.Donor != "q" {
		t.Fatalf("plan of an installed member not adopted: %+v, %v", plan, err)
	}
	// Every member must answer.
	if _, err := planView(target, map[string]Report{"a": held(3, true)}); err == nil {
		t.Fatal("planned a view without a report from every member")
	}

	// A replica changes only the keys it or the donor has unvalidated, and
	// it needs the donor's answer for its own.
	plan = Plan{Base: at(5), Donor: "b", Exact: true, Patch: map[string]*KeyState{"k": {Revision: 2, ID: 7}}}
	mine := held(5, true)
	mine.Pending = map[string]*KeyState{"mine": {Revision: 4, ID: 9}, "gone": {Revision: 1, ID: 3}}
	donor := Report{Wanted: map[string]*KeyState{"mine": {Revision: 3, ID: 8}}, Absent: []string{"gone"}}
	changes, ok := plan.patchFor("c", mine, donor)
	if !ok || len(changes) != 3 || changes["k"].ID != 7 || changes["mine"].ID != 8 || changes["gone"] != nil {
		t.Fatalf("changes %+v, ok=%t", changes, ok)
	}
	if _, ok := plan.patchFor("c", mine, Report{}); ok {
		t.Fatal("patched without the donor's state for a key this replica has unvalidated")
	}
	if _, ok := plan.patchFor("c", held(5, false), donor); ok {
		t.Fatal("patched a store that does not know its unvalidated keys")
	}
	if _, ok := plan.patchFor("c", held(4, true), donor); ok {
		t.Fatal("patched a store at another view")
	}
	if changes, ok := plan.patchFor("b", held(5, true), Report{}); !ok || len(changes) != 0 {
		t.Fatal("the donor has something to change")
	}
}

// What an install writes is what differs, whatever the size of the store.
func TestRecovery_InstallWritesOnlyTheKeysThatDiffer(t *testing.T) {
	f := storedFixture(t, "a")
	a := f.nodes["a"]
	for i := range 200 {
		f.put(t, "a", uint64(i+1), fmt.Sprintf("key-%03d", i), "same", "a")
	}
	image := accepted(a)
	changed := *image["key-007"]
	changed.Value = &Value{Key: "key-007", Value: []byte("new"), Hlc: changed.Clock + 1}
	changed.Clock++
	changed.Revision++
	image["key-007"] = &changed
	delete(image, "key-008")
	image["added"] = &KeyState{Value: &Value{Key: "added", Value: []byte("x"), Hlc: 5}, Clock: 5, Revision: 1, ID: 1}

	next := f.later("a")
	a.Observe(next)
	if err := a.install(Checkpoint{Roster: next, Keys: image}); err != nil {
		t.Fatal(err)
	}
	if got := a.disk.lastInstall; got.written != 2 || got.removed != 1 {
		t.Fatalf("an install that changed 2 of 200 keys and dropped 1 wrote %d and removed %d", got.written, got.removed)
	}
	f.lease(a, next)
	requireResult(t, a, Request{Key: "key-007", ID: 900}, Result{Before: &Value{Value: []byte("new")}})
	if got, _, _ := a.Try(Request{Key: "key-008", ID: 901}); got.Before != nil {
		t.Fatal("a dropped key is still read")
	}
	if c := a.cells["key-009"]; c == nil || !bytes.Equal(c.state.Value.Value, []byte("same")) {
		t.Fatal("an untouched key changed")
	}
}
