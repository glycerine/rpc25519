package zeusdb

// View changes without Raft. ZeusDB reads and writes nothing in Tube; a new
// view's members agree on its starting image from what they hold themselves.
// These tests run real Services, with real in-memory stores unless noted,
// wired to each other without a network.
//
//	go test -count=1 -run '^TestRecovery' .

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"math/rand"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/glycerine/rpc25519/tube"
	"github.com/glycerine/rpc25519/tube/dbclient"
)

// recoveryPeer is a Service with an event loop and no network. dir selects a
// store on disk, "" an in-memory store, and ram no store at all.
func recoveryPeer(t *testing.T, id string, ram bool, dir string) *Service {
	t.Helper()
	s := &Service{id: id, member: &tube.RMember{}, transport: &circuitPeer{links: map[string]*peerLink{}},
		events: make(chan func()), done: make(chan struct{})}
	unreachable := errors.New("no route in this test")
	s.ask = func(context.Context, string, string, tube.RMVersionTuple) (Report, error) {
		return Report{}, unreachable
	}
	s.pull = func(context.Context, string, string, tube.RMVersionTuple) (map[string]*Value, error) {
		return nil, unreachable
	}
	if ram {
		s.ram = &ramImage{view: diskView{Cluster: "cluster", Tablespace: "table", Joined: []string{id}}}
	} else {
		path, noDisk := "zeusdb-recovery-"+id, true
		if dir != "" {
			path, noDisk = dir, false
		}
		disk, err := openStore(id, path, "cluster", "table", noDisk)
		if err != nil {
			t.Fatal(err)
		}
		s.disk = disk
	}
	stop := make(chan struct{})
	finished := make(chan struct{})
	go func() {
		defer close(finished)
		for {
			select {
			case f := <-s.events:
				f()
			case <-stop:
				return
			}
		}
	}()
	t.Cleanup(func() {
		close(stop)
		<-finished
		s.closeStore()
	})
	return s
}

// recoveryNet connects peers the way their circuits would: a request is
// served on the far member's event loop, and only to a caller it lists.
type recoveryNet struct {
	t      *testing.T
	peers  map[string]*Service
	down   map[string]bool
	asked  []string // "from>to" for every report request
	pulled []string // "from<to" for every image copy that was started
	pages  int      // image pages served
}

func connect(t *testing.T, peers ...*Service) *recoveryNet {
	n := &recoveryNet{t: t, peers: map[string]*Service{}, down: map[string]bool{}}
	for _, s := range peers {
		n.add(s)
	}
	return n
}

func (n *recoveryNet) add(s *Service) {
	n.peers[s.id] = s
	from := s.id
	s.ask = func(ctx context.Context, id, _ string, view tube.RMVersionTuple) (Report, error) {
		n.asked = append(n.asked, from+">"+id)
		p := n.peers[id]
		if p == nil || n.down[id] || n.down[from] {
			return Report{}, ErrUnavailable
		}
		var r Report
		var ok bool
		if err := p.onLoop(ctx, func() {
			if p.observed != nil && p.observed.Members[from] != "" {
				r, ok = p.report(view)
			}
		}); err != nil || !ok {
			return Report{}, ErrUnavailable
		}
		return r, nil
	}
	s.pull = func(ctx context.Context, id, _ string, view tube.RMVersionTuple) (map[string]*Value, error) {
		p := n.peers[id]
		if p == nil || n.down[id] || n.down[from] {
			return nil, ErrUnavailable
		}
		started := false
		return copyImage(view, func(q imageRequest) (imagePage, error) {
			var page imagePage
			var ok bool
			if err := p.onLoop(ctx, func() {
				if p.m != nil && p.m.roster.Members[from] != "" {
					page, ok = p.page(q)
				}
			}); err != nil || !ok {
				return imagePage{}, ErrUnavailable
			}
			if !started {
				started = true
				n.pulled = append(n.pulled, from+"<"+id)
			}
			n.pages++
			return page, nil
		})
	}
}

// view is view (1, version) of members, each named after its id and each
// with tenure since the first view. Its fence has long passed.
func view(version int64, ids ...string) Roster {
	v := Roster{View: tube.RMVersionTuple{CzarLeaseEpoch: 1, WithinCzarVersion: version, CzarLeaseUntilTm: time.Now().Add(-time.Hour)},
		Members: map[string]string{}, Routes: map[string]string{}, Tenure: map[string]Tenure{}}
	for _, id := range ids {
		v.Members[id] = id
		v.Routes[id] = "test://" + id
		v.Tenure[id] = Tenure{Epoch: 1}
	}
	return v
}

// see delivers a membership upcall and an operating grant for it.
func (n *recoveryNet) see(v Roster, ids ...string) {
	n.t.Helper()
	if len(ids) == 0 {
		ids = slices.Sorted(maps.Keys(v.Members))
	}
	for _, id := range ids {
		s := n.peers[id]
		if err := s.onLoop(n.t.Context(), func() {
			s.observe(v)
			s.grant = tube.OperatingLeaseRenewal{Vers: v.View, Until: time.Now().Add(time.Hour)}
		}); err != nil {
			n.t.Fatal(err)
		}
	}
}

func (n *recoveryNet) installed(id string, v Roster) bool {
	s := n.peers[id]
	var ok bool
	if err := s.onLoop(n.t.Context(), func() { ok = s.m != nil && s.m.roster.View.VersionEqual(&v.View) }); err != nil {
		n.t.Fatal(err)
	}
	return ok
}

// open delivers v to its members and runs their view change to the end:
// every member installed and past the barrier.
func (n *recoveryNet) open(v Roster) {
	n.t.Helper()
	ids := slices.Sorted(maps.Keys(v.Members))
	n.see(v)
	var last error
	for range 4 {
		done := true
		for _, id := range ids {
			if err := n.peers[id].reconcile(n.t.Context()); err != nil {
				last = err
			}
			done = done && n.installed(id, v)
		}
		if done {
			n.pump(ids...)
			for _, id := range ids {
				s := n.peers[id]
				var ready bool
				_ = s.onLoop(n.t.Context(), func() { ready = s.leased() && s.m.ready() })
				if !ready {
					n.t.Fatalf("%s installed view %s but is not serving", id, v.View.Short())
				}
			}
			return
		}
	}
	n.t.Fatalf("view %s was not installed by all of %v: %v", v.View.Short(), ids, last)
}

// pump runs exchanges between the given members until nothing changes.
func (n *recoveryNet) pump(ids ...string) {
	n.t.Helper()
	ctx := n.t.Context()
	for range 40 {
		for _, from := range ids {
			for _, to := range ids {
				if from == to || n.down[from] || n.down[to] {
					continue
				}
				src, dst := n.peers[from], n.peers[to]
				var pkt Packet
				var send bool
				_ = src.onLoop(ctx, func() {
					if src.leased() {
						src.m.progress()
						pkt, send = src.m.packet(to), true
					}
				})
				if !send {
					continue
				}
				_ = dst.onLoop(ctx, func() {
					if dst.leased() && dst.m.roster.View.VersionEqual(&pkt.View) {
						dst.m.receive(pkt)
					}
				})
			}
		}
	}
}

// start queues a transaction at a member without waiting for it.
func (n *recoveryNet) start(id string, tx Transaction) *call {
	n.t.Helper()
	program, keys, readOnly, err := tx.prepare()
	if err != nil {
		n.t.Fatal(err)
	}
	c := &call{tx: program, keys: keys, readOnly: readOnly, result: make(chan callResult, 1)}
	s := n.peers[id]
	if err := s.onLoop(n.t.Context(), func() {
		s.m.queue = append(s.m.queue, c)
		s.m.progress()
		if len(s.m.ids) == 1 && s.m.seen[s.id] > s.m.val[s.id] {
			s.m.progress() // as Run does for a view of one
		}
	}); err != nil {
		n.t.Fatal(err)
	}
	return c
}

// run completes a transaction among the given members.
func (n *recoveryNet) run(id string, tx Transaction, among ...string) Result {
	n.t.Helper()
	c := n.start(id, tx)
	n.pump(among...)
	select {
	case got := <-c.result:
		if got.err != nil {
			n.t.Fatal(got.err)
		}
		return got.res
	default:
		n.t.Fatalf("transaction at %s did not complete", id)
		return Result{}
	}
}

// records returns a member's records as its machine holds them, and as its
// store holds them (nil for a replica without one).
func (n *recoveryNet) records(id string) (memory, stored map[string]*Value) {
	n.t.Helper()
	s := n.peers[id]
	if err := s.onLoop(n.t.Context(), func() {
		if s.m != nil {
			memory = maps.Clone(s.m.keys)
		}
		if s.disk != nil {
			snap, err := s.disk.snapshot(true)
			if err != nil {
				n.t.Error(err)
			}
			stored = snap.Keys
		}
	}); err != nil {
		n.t.Fatal(err)
	}
	return
}

func (n *recoveryNet) expect(id string, want map[string]string) {
	n.t.Helper()
	memory, stored := n.records(id)
	check := func(where string, got map[string]*Value) {
		n.t.Helper()
		if len(got) != len(want) {
			n.t.Fatalf("%s holds %d records %s, want %d: %v", id, len(got), where, len(want), slices.Sorted(maps.Keys(got)))
		}
		for k, v := range want {
			if got[k] == nil || string(got[k].Val) != v {
				n.t.Fatalf("%s holds %q=%v %s, want %q", id, k, got[k], where, v)
			}
		}
	}
	check("in memory", memory)
	if stored != nil {
		check("on disk", stored)
	}
}

// A tablespace starts empty only where its founder is. Any other set of
// empty replicas cannot tell a new tablespace from one whose holders are all
// away, and stays closed.
func TestRecovery_OnlyTheFounderStartsATablespace(t *testing.T) {
	for _, ram := range []bool{false, true} {
		t.Run(fmt.Sprintf("ram=%t", ram), func(t *testing.T) {
			a, b := recoveryPeer(t, "a", ram, ""), recoveryPeer(t, "b", ram, "")
			n := connect(t, a, b)

			first := view(1, "a", "b") // both vouched for, neither the founder
			n.see(first)
			for _, s := range []*Service{a, b} {
				if err := s.reconcile(t.Context()); !errors.Is(err, errNoCurrentReplica) {
					t.Fatalf("%s: empty replicas without the founder: %v", s.id, err)
				}
				if n.installed(s.id, first) {
					t.Fatalf("%s opened a tablespace that nobody may start", s.id)
				}
			}

			founded := view(2, "a", "b")
			founded.Tenure["a"] = Tenure{Epoch: 1, Founder: true}
			n.open(founded)
			n.expect("a", map[string]string{})
			n.expect("b", map[string]string{})
			if len(n.pulled) != 0 {
				t.Fatalf("an empty image was copied: %v", n.pulled)
			}
			n.run("a", Transaction{txPut("k", "v")}, "a", "b")
			n.expect("b", map[string]string{"k": "v"})
		})
	}
}

// founded opens view 1 of ids with the first as founder.
func (n *recoveryNet) founded(ids ...string) Roster {
	n.t.Helper()
	v := view(1, ids...)
	v.Tenure[ids[0]] = Tenure{Epoch: 1, Founder: true}
	n.open(v)
	return v
}

// The Zeus case. A member fails with transactions in flight. The survivors
// keep the R-INVs they accepted; each replays to the other what it alone
// holds, and the view opens with all of them, with no record copied and no
// record written that was already in place.
func TestRecovery_SurvivorsReplayWhatAnyOfThemHolds(t *testing.T) {
	for _, ram := range []bool{false, true} {
		t.Run(fmt.Sprintf("ram=%t", ram), func(t *testing.T) {
			a, b, c := recoveryPeer(t, "a", ram, ""), recoveryPeer(t, "b", ram, ""), recoveryPeer(t, "c", ram, "")
			n := connect(t, a, b, c)
			n.founded("a", "b", "c")
			for i := range 200 {
				n.run("a", Transaction{txPut(fmt.Sprintf("old-%03d", i), "published")}, "a", "b", "c")
			}

			// a issues two transactions. b accepts both, c only the first,
			// and a goes silent before either is acknowledged everywhere.
			first := n.start("a", Transaction{txPut("x", "1"), txPut("y", "1")})
			second := n.start("a", Transaction{txPut("x", "2")})
			var pkt Packet
			_ = a.onLoop(t.Context(), func() { pkt = a.m.packet("") })
			if len(pkt.Slots) != 2 {
				t.Fatalf("setup: a has %d slots outstanding", len(pkt.Slots))
			}
			deliver := func(to *Service, slots ...Slot) {
				p := pkt
				p.To, p.Slots = to.id, slots
				_ = to.onLoop(t.Context(), func() { to.m.receive(p) })
			}
			deliver(b, pkt.Slots...)
			deliver(c, pkt.Slots[0])
			n.down["a"] = true

			next := view(2, "b", "c")
			n.asked, n.pulled = nil, nil
			n.open(next)
			for _, pending := range []*call{first, second} {
				select {
				case got := <-pending.result:
					t.Fatalf("a's caller was answered %+v by a member that failed", got)
				default:
				}
			}

			want := map[string]string{"x": "2", "y": "1"}
			for i := range 200 {
				want[fmt.Sprintf("old-%03d", i)] = "published"
			}
			n.expect("b", want)
			n.expect("c", want)
			if len(n.pulled) != 0 {
				t.Fatalf("survivors that hold the previous view copied records: %v", n.pulled)
			}
			if !slices.Contains(n.asked, "b>c") || !slices.Contains(n.asked, "c>b") {
				t.Fatalf("the survivors did not ask each other what they hold: %v", n.asked)
			}
			if !ram {
				// b held everything. c lacked one slot of one record.
				if got := b.disk.lastInstall; got.written != 0 || got.removed != 0 {
					t.Fatalf("b, which held every slot, wrote %d and removed %d of its 202 records", got.written, got.removed)
				}
				if got := c.disk.lastInstall; got.written != 1 || got.removed != 0 {
					t.Fatalf("c, which lacked one slot, wrote %d and removed %d of its 202 records", got.written, got.removed)
				}
			}
			// The new view works, and what it recovered is ordinary data.
			got := n.run("c", Transaction{txGet("x"), txPut("x", "3")}, "b", "c")
			if !matchesPayload(got.Before[0], word("2")) {
				t.Fatalf("read after recovery: %v", got.Before[0])
			}
		})
	}
}

// The hazard that the Raft manifest used to cover. c is dropped; a and b
// commit without it; then a and b are away and c returns beside a new
// member. c holds a view that it did install, and data, and nothing tells it
// that it is stale except the membership service: c's tenure starts over
// when it is admitted again. The view stays closed. When a member that does
// hold the later commits is in the roster, the view opens from that member's
// store and c's is replaced.
func TestRecovery_StaleReturnerCannotSeedAView(t *testing.T) {
	a, b, c, d := recoveryPeer(t, "a", false, ""), recoveryPeer(t, "b", false, ""), recoveryPeer(t, "c", false, ""), recoveryPeer(t, "d", false, "")
	n := connect(t, a, b, c, d)
	n.founded("a", "b", "c")
	n.run("a", Transaction{txPut("k", "1"), txPut("only-in-view-1", "x")}, "a", "b", "c")

	n.down["c"] = true
	n.open(view(2, "a", "b"))
	n.run("a", Transaction{txPut("k", "2"), {Kind: Delete, Key: "only-in-view-1"}}, "a", "b")

	// a and b go away. c is admitted again, with a newcomer.
	n.down["a"], n.down["b"], n.down["c"] = true, true, false
	back := view(3, "c", "d")
	back.Tenure["c"] = Tenure{Epoch: 1, Version: 3}
	back.Tenure["d"] = Tenure{Epoch: 1, Version: 3}
	n.see(back)
	for _, s := range []*Service{c, d} {
		if err := s.reconcile(t.Context()); !errors.Is(err, errNoCurrentReplica) {
			t.Fatalf("%s: a view with only a stale store and an empty one: %v", s.id, err)
		}
		if n.installed(s.id, back) {
			t.Fatalf("%s opened view 3 from a store that missed view 2", s.id)
		}
	}

	// b comes back. It was in every view since the one it holds.
	n.down["b"] = false
	whole := view(4, "b", "c", "d")
	whole.Tenure["c"] = Tenure{Epoch: 1, Version: 3}
	whole.Tenure["d"] = Tenure{Epoch: 1, Version: 3}
	n.pulled = nil
	n.open(whole)
	for _, id := range []string{"b", "c", "d"} {
		n.expect(id, map[string]string{"k": "2"})
	}
	if !slices.Equal(n.pulled, []string{"c<b", "d<b"}) {
		t.Fatalf("copies made: %v; want c and d each copying from b", n.pulled)
	}
	// c's store is replaced by difference: one record rewritten, one removed.
	if got := c.disk.lastInstall; got.written != 1 || got.removed != 1 {
		t.Fatalf("replacing c's stale store wrote %d and removed %d", got.written, got.removed)
	}
}

// A store is copied a page at a time, so its size is not bounded by what one
// message may carry.
func TestRecovery_JoinerCopiesTheImageInPages(t *testing.T) {
	a, j := recoveryPeer(t, "a", true, ""), recoveryPeer(t, "j", false, "")
	n := connect(t, a, j)
	n.founded("a")
	want := map[string]string{}
	big := strings.Repeat("v", 100<<10)
	for i := range 30 { // 3 MiB, more than twice the largest fragment
		k := fmt.Sprintf("key-%02d", i)
		n.run("a", Transaction{txPut(k, big)}, "a")
		want[k] = big
	}
	n.run("a", Transaction{txPut("", "the empty key is a key")}, "a")
	want[""] = "the empty key is a key"

	n.open(view(2, "a", "j"))
	n.expect("j", want)
	if !slices.Equal(n.pulled, []string{"j<a"}) {
		t.Fatalf("copies: %v", n.pulled)
	}
	if min := 3 << 20 / imagePageBytes; n.pages < min {
		t.Fatalf("a 3 MiB image arrived in %d pages; a page holds at most %d bytes", n.pages, imagePageBytes)
	}
	n.run("j", Transaction{txPut("after", "join")}, "a", "j")
	want["after"] = "join"
	n.expect("a", want)
	n.expect("j", want)
}

// Until every member has installed a view, a later view may be recovered
// without the image this one starts from. So nothing is answered and nothing
// is issued in a view before each member has heard from all the others, and
// a member hands out its image only while it holds exactly that.
func TestRecovery_NothingIsServedBehindTheBarrier(t *testing.T) {
	a, b := recoveryPeer(t, "a", false, ""), recoveryPeer(t, "b", false, "")
	n := connect(t, a, b)
	n.founded("a")
	n.run("a", Transaction{txPut("x", "1")}, "a")

	next := view(2, "a", "b")
	n.see(next)
	if err := a.reconcile(t.Context()); err != nil || !n.installed("a", next) {
		t.Fatalf("a did not install view 2: %v", err)
	}
	read := n.start("a", Transaction{txGet("x")})
	write := n.start("a", Transaction{txPut("x", "2")})
	var scanErr error
	var issued int
	_ = a.onLoop(t.Context(), func() {
		_, scanErr = a.scan(dbclient.Scan{})
		issued = len(a.m.slots)
	})
	select {
	case got := <-read.result:
		t.Fatalf("a answered a read %+v before b had installed the view", got)
	default:
	}
	if issued != 0 || !errors.Is(scanErr, dbclient.ErrScanPending) {
		t.Fatalf("before b installed: %d slots issued, scan error %v", issued, scanErr)
	}

	// b copies the image from a, which still holds exactly that.
	if err := b.reconcile(t.Context()); err != nil || !n.installed("b", next) {
		t.Fatalf("b did not install view 2: %v", err)
	}
	n.pump("a", "b")
	if got := <-read.result; got.err != nil || !matchesPayload(got.res.Before[0], word("1")) {
		t.Fatalf("read once the view is open: %+v", got)
	}
	if got := <-write.result; got.err != nil {
		t.Fatalf("write once the view is open: %v", got.err)
	}
	n.expect("b", map[string]string{"x": "2"})

	// a has moved on from the image; it no longer serves it.
	var served bool
	_ = a.onLoop(t.Context(), func() { _, served = a.page(imageRequest{View: next.View}) })
	if served {
		t.Fatal("a served the view's starting image after accepting a slot in it")
	}
}

// A process that restarts is a new incarnation of the same node, with the
// store its predecessor left. If the node never dropped out of the roster,
// the membership service vouches for that store and the node resumes from
// it. If the node was dropped in between, it does not.
func TestRecovery_RestartedNodeResumesFromItsStore(t *testing.T) {
	dir := t.TempDir()
	first := recoveryPeer(t, "a-1", false, dir)
	n := connect(t, first)
	v1 := view(1, "a-1")
	v1.Members["a-1"] = "a"
	v1.Tenure["a-1"] = Tenure{Epoch: 1, Founder: true}
	n.open(v1)
	n.run("a-1", Transaction{txPut("kept", "across the restart"), txPut("gone", "x")}, "a-1")
	n.run("a-1", Transaction{{Kind: Delete, Key: "gone"}}, "a-1")
	first.closeStore()
	first.disk = nil
	first.ram = &ramImage{}

	restart := func(id string, version int64, tn Tenure) (*recoveryNet, *Service, Roster) {
		s := recoveryPeer(t, id, false, dir)
		net := connect(t, s)
		v := view(version, id)
		v.Members[id] = "a"
		v.Tenure[id] = tn
		return net, s, v
	}

	// Dropped and admitted again: tenure starts with the new view.
	net, dropped, v2 := restart("a-2", 2, Tenure{Epoch: 1, Version: 2})
	net.see(v2)
	if err := dropped.reconcile(t.Context()); !errors.Is(err, errNoCurrentReplica) || net.installed("a-2", v2) {
		t.Fatalf("a node that was out of the roster reopened from its store: %v", err)
	}
	dropped.closeStore()
	dropped.disk = nil
	dropped.ram = &ramImage{}

	// Never dropped: the node's tenure is the founder's, without the
	// founder's standing, which went with the first incarnation.
	net, resumed, v3 := restart("a-3", 3, Tenure{Epoch: 1})
	net.open(v3)
	net.expect("a-3", map[string]string{"kept": "across the restart"})
	if got := resumed.disk.lastInstall; got.written != 0 || got.removed != 0 {
		t.Fatalf("resuming from its own store wrote %d records and removed %d", got.written, got.removed)
	}
	net.run("a-3", Transaction{txPut("new", "after")}, "a-3")
	net.expect("a-3", map[string]string{"kept": "across the restart", "new": "after"})
}

// A store directory is not tied to the node that wrote it. A copy of a
// member's directory, put under another node (to catch a restarted or new
// node up without sending it every record), is a genuine image of the view
// in its header. The node that presents it joins like any member holding
// that view: it replays what it lacks and copies nothing. What the
// membership service vouches for is still the presenting node, so a copied
// store cannot seed a view on its own.
func TestRecovery_StoreCopiedFromAnotherNodeIsUsed(t *testing.T) {
	dirA, dirB := t.TempDir(), t.TempDir()
	first := recoveryPeer(t, "a-1", false, dirA)
	n := connect(t, first)
	v1 := view(1, "a-1")
	v1.Members["a-1"] = "a"
	v1.Tenure["a-1"] = Tenure{Epoch: 1, Founder: true}
	n.open(v1)
	want := map[string]string{}
	for i := range 50 {
		k := fmt.Sprintf("key-%02d", i)
		n.run("a-1", Transaction{txPut(k, "v")}, "a-1")
		want[k] = "v"
	}
	first.closeStore()
	first.disk = nil
	first.ram = &ramImage{}
	if err := os.CopyFS(dirB, os.DirFS(dirA)); err != nil {
		t.Fatal(err)
	}

	// Node b, which has never been in the roster, starts on the copy. Alone,
	// or beside another newcomer, it is not vouched for: closed.
	b := recoveryPeer(t, "b-1", false, dirB)
	alone := connect(t, b)
	v2 := view(2, "b-1")
	v2.Members["b-1"] = "b"
	v2.Tenure["b-1"] = Tenure{Epoch: 1, Version: 2}
	alone.see(v2)
	if err := b.reconcile(t.Context()); !errors.Is(err, errNoCurrentReplica) || alone.installed("b-1", v2) {
		t.Fatalf("a node opened a tablespace from a copied store that nobody vouches for: %v", err)
	}

	// Node a restarts on its own directory and b joins it. b holds the view
	// that a holds, so it is brought up by replay: no record is copied to
	// it, and none is written.
	a := recoveryPeer(t, "a-2", false, dirA)
	both := connect(t, a, b)
	v3 := view(3, "a-2", "b-1")
	v3.Members["a-2"], v3.Members["b-1"] = "a", "b"
	v3.Tenure["b-1"] = Tenure{Epoch: 1, Version: 3}
	both.open(v3)
	both.expect("a-2", want)
	both.expect("b-1", want)
	if len(both.pulled) != 0 {
		t.Fatalf("records were copied to a node that started on a copy of the store: %v", both.pulled)
	}
	if got := b.disk.lastInstall; got.written != 0 || got.removed != 0 {
		t.Fatalf("the node on the copied store wrote %d records and removed %d", got.written, got.removed)
	}
	both.run("b-1", Transaction{txPut("after", "join")}, "a-2", "b-1")
	want["after"] = "join"
	both.expect("a-2", want)
}

// A plan is a function of the members' reports, and replaying it brings
// every store at the base to the same image: the base image plus, for each
// origin, the longest prefix that any of them holds. The reports here are
// what disks give: a pending slot names its keys, and the values are the
// store's current ones.
func TestRecovery_EveryStoreArrivesAtTheSameImage(t *testing.T) {
	rng := rand.New(rand.NewSource(7))
	record := func(k string, n int) *Value {
		return &Value{Key: k, Val: []byte(fmt.Sprint(n)), Vtyp: 7, Hlc: tube.HLC(n)}
	}
	apply := func(keys map[string]*Value, s Slot) {
		for _, c := range s.Patch {
			if c.Value == nil {
				delete(keys, c.Key)
			} else {
				keys[c.Key] = c.Value
			}
		}
	}
	old := testRoster("m0", "m1", "m2", "m3")
	for round := range 400 {
		members := 2 + rng.Intn(3)
		origins := []string{"m0", "m1"}
		// Each origin owns its own keys, as owners in one generation do.
		pipeline := map[string][]Slot{}
		clock := 10
		base := map[string]*Value{}
		for _, o := range origins {
			for k := range 3 {
				if rng.Intn(2) == 0 {
					key := fmt.Sprintf("%s/k%d", o, k)
					base[key] = record(key, k+1)
				}
			}
			for seq := 1; seq <= rng.Intn(7); seq++ {
				s := Slot{Origin: o, Seq: uint64(seq)}
				for _, k := range rng.Perm(3)[:1+rng.Intn(2)] {
					key := fmt.Sprintf("%s/k%d", o, k)
					clock++
					if rng.Intn(4) == 0 {
						s.Patch = append(s.Patch, Change{Key: key})
					} else {
						s.Patch = append(s.Patch, Change{key, record(key, clock)})
					}
				}
				s.Clock = tube.HLC(clock)
				pipeline[o] = append(pipeline[o], s)
			}
		}
		reports := map[string]Report{}
		images := map[string]Snapshot{}
		longest := map[string]int{}
		for m := range members {
			id := fmt.Sprintf("m%d", m)
			snap := Snapshot{Keys: maps.Clone(base), Seen: map[string]uint64{}}
			held := map[string]int{}
			for _, o := range origins {
				held[o] = rng.Intn(len(pipeline[o]) + 1)
				longest[o] = max(longest[o], held[o])
				for _, s := range pipeline[o][:held[o]] {
					apply(snap.Keys, s)
					snap.Clock = max(snap.Clock, s.Clock)
				}
				if held[o] > 0 {
					snap.Seen[o] = uint64(held[o])
				}
			}
			images[id] = snap
			reports[id] = heldReport(old, snap)
		}
		// Validated slots are the ones every member holds; a store may or
		// may not still list them. The rest are pending where they are held.
		for id, snap := range images {
			r := reports[id]
			for _, o := range origins {
				shortest := len(pipeline[o])
				for _, other := range images {
					shortest = min(shortest, int(other.Seen[o]))
				}
				from := rng.Intn(shortest + 1)
				for _, s := range pipeline[o][from:snap.Seen[o]] {
					pending := Slot{Origin: s.Origin, Seq: s.Seq, Clock: s.Clock}
					for _, c := range s.Patch {
						pending.Patch = append(pending.Patch, Change{c.Key, snap.Keys[c.Key]})
					}
					r.Pending = append(r.Pending, pending)
				}
			}
			reports[id] = r
		}
		target := laterRoster(slices.Sorted(maps.Keys(reports))...)
		plan, err := planView(target, reports)
		if err != nil {
			t.Fatalf("round %d: %v", round, err)
		}
		want := maps.Clone(base)
		for _, o := range origins {
			for _, s := range pipeline[o][:longest[o]] {
				apply(want, s)
			}
			if int(plan.Cut[o]) != longest[o] {
				t.Fatalf("round %d: cut of %s is %d, the longest prefix held is %d", round, o, plan.Cut[o], longest[o])
			}
		}
		same := func(a, b *Value) bool { return a.Key == b.Key && a.Hlc == b.Hlc && string(a.Val) == string(b.Val) }
		for id, snap := range images {
			slots, ok := plan.missing(true, old.View, snap.Seen)
			if !ok {
				t.Fatalf("round %d: %s cannot replay the plan", round, id)
			}
			if got := replay(snap.Keys, slots); !maps.EqualFunc(got, want, same) {
				t.Fatalf("round %d: %s arrives at %v, want %v (plan %+v)", round, id, got, want, plan)
			}
		}
		// A store from another view, or one holding a slot beyond the cut,
		// cannot be advanced and has to be replaced.
		if _, ok := plan.missing(true, target.View, nil); ok {
			t.Fatalf("round %d: a store at another view was accepted", round)
		}
		if _, ok := plan.missing(false, tube.RMVersionTuple{}, nil); ok {
			t.Fatalf("round %d: an empty store was accepted for a plan with a base", round)
		}
		beyond := map[string]uint64{"m0": plan.Cut["m0"] + 1}
		if _, ok := plan.missing(true, old.View, beyond); ok {
			t.Fatalf("round %d: a store holding a slot beyond the cut was accepted", round)
		}
	}
}

// Who is current is decided by tenure alone, and the newest view held by a
// current store is the base, whatever else is in the roster.
func TestRecovery_BaseIsTheNewestViewOfAVouchedStore(t *testing.T) {
	at := func(version int64) *tube.RMVersionTuple { v := view(version, "x").View; return &v }
	target := view(9, "a", "b", "c")
	held := func(version int64) Report { return Report{Held: true, Header: *at(version)} }
	since := func(version int64) Tenure { return Tenure{Epoch: 1, Version: version} }

	// b holds a newer view than a but was admitted after it: a later view
	// may have gone on without b. a's view is the base, and b is replaced.
	target.Tenure = map[string]Tenure{"a": since(0), "b": since(6), "c": since(8)}
	plan, err := planView(target, map[string]Report{"a": held(3), "b": held(5), "c": {}})
	if err != nil || !plan.Base.VersionEqual(at(3)) {
		t.Fatalf("base %s, %v; want view 3, the newest held by a vouched store", plan.Base.Short(), err)
	}
	// Both vouched: the newer view wins, since a was a member of it and
	// never installed it, so nothing was published in it without a.
	target.Tenure["b"] = since(5)
	plan, err = planView(target, map[string]Report{"a": held(3), "b": held(5), "c": {}})
	if err != nil || !plan.Base.VersionEqual(at(5)) {
		t.Fatalf("base %s, %v; want view 5", plan.Base.Short(), err)
	}
	// Nobody vouched: closed. Founder standing starts an empty tablespace;
	// it does not make a store current.
	target.Tenure = map[string]Tenure{"a": since(4), "b": since(6), "c": {Epoch: 1, Version: 8, Founder: true}}
	if _, err := planView(target, map[string]Report{"a": held(3), "b": held(5), "c": held(2)}); !errors.Is(err, errNoCurrentReplica) {
		t.Fatalf("no vouched store: %v", err)
	}
	// A member the service says nothing about is not vouched.
	target.Tenure = map[string]Tenure{}
	if _, err := planView(target, map[string]Report{"a": held(3), "b": held(5), "c": {}}); !errors.Is(err, errNoCurrentReplica) {
		t.Fatalf("no tenure at all: %v", err)
	}
	// A member that has installed the view settles it for the others.
	chosen := Plan{Base: *at(5), Cut: map[string]uint64{"q": 2}}
	plan, err = planView(target, map[string]Report{"a": held(3), "b": {Installed: true, Plan: chosen}, "c": {}})
	if err != nil || !plan.Base.VersionEqual(&chosen.Base) || plan.Cut["q"] != 2 {
		t.Fatalf("plan of an installed member not adopted: %+v, %v", plan, err)
	}
	// Every member must answer.
	if _, err := planView(target, map[string]Report{"a": held(3)}); err == nil {
		t.Fatal("planned a view without a report from every member")
	}
}
