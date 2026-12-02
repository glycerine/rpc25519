//go:build synctest

package zeusdb

// Pre-copy with real Tube membership, rpc25519 circuits and YogaDB stores on
// disk, on the simulated network: a node copies a serving member's store
// directory while it is outside the roster, and then joins.
//
//	go test -tags synctest -count=1 -run '^TestPrecopy' .

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	rpc "github.com/glycerine/rpc25519"
	"github.com/glycerine/rpc25519/tube"
	"github.com/glycerine/rpc25519/tube/storesync"
)

type precopyHarness struct {
	t    *testing.T
	base string
	cfg  *tube.TubeConfig
	done func()
}

func newPrecopyHarness(t *testing.T, seed int64, cluster int) *precopyHarness {
	t.Helper()
	rpc.PrepareForSimnet(seed, true)
	cfg := tube.NewTubeConfigTest(3, t.Name(), true)
	cfg.InitialSimnetScenario = seed
	cfg.RpcCfg.InitialSimnetScenario = seed
	clus, _, _, _ := tube.SetupTestClusterWithCustomConfig(cfg, t, 3, 0, cluster)
	sim := cfg.RpcCfg.GetSimnet()
	return &precopyHarness{t: t, base: t.TempDir(), cfg: cfg, done: func() { clus.Close(); <-sim.Halt.Done.Chan }}
}

// store is where the node called name keeps its ZeusDB store.
func (h *precopyHarness) store(name string) string {
	return filepath.Join(h.base, "zeus-"+name)
}

func (h *precopyHarness) config(name, role string) tube.TubeConfig {
	h.t.Setenv("ZEUSDB_DATA_DIR", h.store(name))
	c := *h.cfg
	c.NoDisk = false
	c.DataDir = filepath.Join(h.base, fmt.Sprintf("tube-%s-%s-%d", name, role, time.Now().UnixNano()))
	return c
}

func (h *precopyHarness) start(name string) (*Service, func()) {
	h.t.Helper()
	return startMember(h.t, h.config(name, "member"), name)
}

// precopy is what the node called name runs before it starts its member.
func (h *precopyHarness) precopy(name string, pc storesync.PrecopyConfig) (storesync.PrecopyStats, error) {
	h.t.Helper()
	c := h.config(name, "precopy")
	c.MyName = name
	c.PeerServiceName = tube.TUBE_CLIENT
	c.ClockDriftBound = 500 * time.Millisecond
	ctx, cancel := context.WithTimeout(h.t.Context(), 10*time.Minute)
	defer cancel()
	stats, err := Precopy(ctx, h.t.Name(), &c, pc)
	time.Sleep(time.Second) // the simulated host frees its name
	return stats, err
}

func (h *precopyHarness) taken(s *Service) (got syncStats) {
	h.t.Helper()
	if err := s.onLoop(h.t.Context(), func() { got = s.lastSync }); err != nil {
		h.t.Fatal(err)
	}
	return got
}

// A node pre-copies while the tablespace serves, and then joins.
//
// During the pre-copy nothing changes for the members: the roster and its
// version stay as they were, and the member that gives the copy takes
// transactions throughout, on a database that is in snapshot mode and never
// closed. The node's own store is not touched. When the node joins, the view
// change gives it the store directory as it would any new member, but the
// push starts from the pre-copy and sends what differs, not the store.
//
// The slots that the giver accepted while it gave the pre-copy have long been
// validated and dropped when the node joins. The node must not present the
// pre-copy as a store of that view, or the view change would look for them.
func TestPrecopyThenJoin(t *testing.T) {
	defer runtime.GOMAXPROCS(runtime.GOMAXPROCS(1))
	synctest.Test(t, func(t *testing.T) {
		h := newPrecopyHarness(t, 98, 830)
		defer h.done()
		const records, size = 20, 100 << 10
		value := func(fill string) string { return strings.Repeat(fill, size) }

		a, stopA := h.start("a")
		defer stopA()
		waitRoster(t, a, 1)
		for i := range records {
			mustTx(t, a, Transaction{txPut(fmt.Sprintf("key-%03d", i), value("v"))})
		}
		var before tube.RMVersionTuple
		_ = a.onLoop(t.Context(), func() { before = a.m.roster.View })

		// The tablespace takes transactions for as long as the pre-copy runs.
		stop := make(chan struct{})
		written := make(chan int, 1)
		go func() {
			n := 0
			for {
				select {
				case <-stop:
					written <- n
					return
				default:
				}
				mustTx(t, a, Transaction{txPut(fmt.Sprintf("during-%04d", n), fmt.Sprintf("written while b pre-copied, %d", n))})
				n++
				time.Sleep(20 * time.Millisecond)
			}
		}()
		// Two rounds, though the first settles it: the second starts from
		// what the first left, the frozen files with the log replayed.
		stats, err := h.precopy("b", storesync.PrecopyConfig{Rounds: 2, Settle: 1})
		close(stop)
		during := <-written
		if err != nil {
			t.Fatal(err)
		}
		if stats.Skipped != "" || len(stats.Rounds) == 0 {
			t.Fatalf("no pre-copy was made: %+v", stats)
		}
		for i, r := range stats.Rounds {
			t.Logf("round %d: %d bytes sent; %d files of %d bytes, and a log of %d bytes in %d files",
				i+1, r.Sent, r.Files, r.Bytes, r.Log, r.Segments)
		}
		whole := stats.Rounds[0].Sent
		if whole < records*size || stats.Rounds[0].From != a.id {
			t.Fatalf("the first round sent %d bytes from %q; want the %d-byte store from %s", whole, stats.Rounds[0].From, records*size, a.id)
		}
		if len(stats.Rounds) != 2 || stats.Rounds[1].Sent > whole/3 || stats.Rounds[0].Segments < 1 || stats.Rounds[0].Log == 0 {
			t.Fatalf("rounds %+v; want a second that sends little, because the node replayed the log of the first", stats.Rounds)
		}
		if during == 0 {
			t.Fatal("no transaction was answered while the node pre-copied")
		}
		t.Logf("%d transactions were answered while the node pre-copied", during)

		// Nothing changed for the members.
		var after tube.RMVersionTuple
		var members int
		var frozen, serving bool
		var failed error
		var path string
		_ = a.onLoop(t.Context(), func() {
			after, members = a.m.roster.View, len(a.m.ids)
			frozen, serving, failed, path = a.disk.frozen, a.leased(), a.fatal(), a.disk.path
		})
		if !after.VersionEqual(&before) || members != 1 {
			t.Fatalf("the roster changed while a node pre-copied: %v with %d members, was %v", after.Short(), members, before.Short())
		}
		if frozen || !serving || failed != nil {
			t.Fatalf("the giver after the pre-copy: in snapshot mode %t, serving %t, error %v", frozen, serving, failed)
		}
		if !everInSnapshot(path) {
			t.Fatal("the giver's database was never in snapshot mode")
		}
		if left := append(snapshotLeft(path), beside(path)...); len(left) != 0 {
			t.Fatalf("left in or beside the giver's store: %v", left)
		}
		// The node has a pre-copy from a, and still no store.
		if got := storesync.PrecopyGiver(h.store("b")); got != a.id {
			t.Fatalf("the pre-copy is from %q; want %s", got, a.id)
		}
		if _, err := os.Stat(h.store("b")); err == nil {
			t.Fatal("the pre-copy created the node's store")
		}

		// Two more records of 100 KiB change before the node joins, and one
		// is deleted.
		mustTx(t, a, Transaction{txPut("key-003", value("w"))})
		mustTx(t, a, Transaction{txPut("late", value("n")), {Kind: Delete, Key: "key-005"}})

		b, stopB := h.start("b")
		defer stopB()
		waitRoster(t, a, 2)
		waitRoster(t, b, 2)
		taken := h.taken(b)
		if taken.from != a.id || !taken.precopied {
			t.Fatalf("the node was given its store by %q, from a pre-copy: %t; want by %s, from the pre-copy", taken.from, taken.precopied, a.id)
		}
		t.Logf("the push that admitted the node sent %d bytes; the store was %d", taken.bytes, whole)
		if taken.bytes > whole/3 {
			t.Fatalf("the push that admitted the node sent %d bytes; it had pre-copied the %d-byte store and two records had changed since", taken.bytes, whole)
		}
		// It holds what a holds: the store, what was written while it
		// pre-copied, and what was written after.
		got := mustTx(t, b, Transaction{txGet("key-003"), txGet("late"), txGet("key-005"), txGet("key-019")})
		if string(got.Before[0].Val) != value("w") || string(got.Before[1].Val) != value("n") || got.Before[2] != nil || string(got.Before[3].Val) != value("v") {
			t.Fatal("the node that joined from a pre-copy does not hold the current store")
		}
		for n := range during {
			want := fmt.Sprintf("written while b pre-copied, %d", n)
			if got := mustTx(t, b, Transaction{txGet(fmt.Sprintf("during-%04d", n))}); got.Before[0] == nil || string(got.Before[0].Val) != want {
				t.Fatalf("the node lacks during-%04d, answered while it pre-copied", n)
			}
		}
		mustTx(t, b, Transaction{txPut("after", "join")})
		if got := mustTx(t, a, Transaction{txGet("after")}); got.Before[0] == nil || string(got.Before[0].Val) != "join" {
			t.Fatal("a write through the new member did not reach the other")
		}
		// The pre-copy has served.
		for range 50 {
			if len(beside(h.store("b"))) == 0 {
				break
			}
			time.Sleep(100 * time.Millisecond)
		}
		if left := beside(h.store("b")); len(left) != 0 {
			t.Fatalf("left beside the new member's store: %v", left)
		}
	})
}

// The member that gave the pre-copy may be gone when the node joins. The
// node is given the store by a member that has it, starting from another
// member's pre-copy, and ends up with exactly that member's store.
func TestPrecopyFromAMemberThatLeaves(t *testing.T) {
	defer runtime.GOMAXPROCS(runtime.GOMAXPROCS(1))
	synctest.Test(t, func(t *testing.T) {
		h := newPrecopyHarness(t, 99, 831)
		defer h.done()
		const records, size = 12, 100 << 10
		value := func(i int, fill string) string { return fmt.Sprintf("%03d", i) + strings.Repeat(fill, size-3) }
		a, stopA := h.start("a")
		defer stopA()
		waitRoster(t, a, 1)
		for i := range records {
			mustTx(t, a, Transaction{txPut(fmt.Sprintf("key-%03d", i), value(i, "v"))})
		}
		b, stopB := h.start("b")
		defer stopB()
		waitRoster(t, a, 2)
		waitRoster(t, b, 2)

		// c pre-copies. The czar, a, is asked first.
		stats, err := h.precopy("c", storesync.PrecopyConfig{Rounds: 1})
		if err != nil || len(stats.Rounds) != 1 {
			t.Fatalf("pre-copy: %+v, %v", stats, err)
		}
		giver := stats.Rounds[0].From
		stayed, stopGiver := b, stopA
		if giver == b.id {
			stayed, stopGiver = a, stopB
		}
		mustTx(t, stayed, Transaction{txPut("key-005", value(5, "w"))})

		// The giver leaves. The other member carries on alone.
		stopGiver()
		waitRoster(t, stayed, 1)
		mustTx(t, stayed, Transaction{txPut("alone", "written after the giver left")})

		c, stopC := h.start("c")
		defer stopC()
		waitRoster(t, stayed, 2)
		waitRoster(t, c, 2)
		taken := h.taken(c)
		if taken.from != stayed.id || !taken.precopied {
			t.Fatalf("the node was given its store by %q, from a pre-copy: %t; want by %s, from the pre-copy of %s",
				taken.from, taken.precopied, stayed.id, giver)
		}
		t.Logf("pre-copied %d bytes from a member that left; the remaining member's push sent %d", stats.Rounds[0].Sent, taken.bytes)
		for i := range records {
			want := value(i, "v")
			if i == 5 {
				want = value(i, "w")
			}
			if got := mustTx(t, c, Transaction{txGet(fmt.Sprintf("key-%03d", i))}); got.Before[0] == nil || string(got.Before[0].Val) != want {
				t.Fatalf("the node holds the wrong key-%03d", i)
			}
		}
		if got := mustTx(t, c, Transaction{txGet("alone")}); got.Before[0] == nil || string(got.Before[0].Val) != "written after the giver left" {
			t.Fatal("the node lacks a record written after its pre-copy's giver left")
		}
		mustTx(t, c, Transaction{txPut("after", "join")})
		if got := mustTx(t, stayed, Transaction{txGet("after")}); got.Before[0] == nil || string(got.Before[0].Val) != "join" {
			t.Fatal("a write through the new member did not reach the other")
		}
	})
}

// When a node does not pre-copy: the first node of a tablespace has nobody
// to copy from, and a node whose name is still in the roster restarts on its
// own store and should not keep the others waiting.
func TestPrecopySkipped(t *testing.T) {
	defer runtime.GOMAXPROCS(runtime.GOMAXPROCS(1))
	synctest.Test(t, func(t *testing.T) {
		h := newPrecopyHarness(t, 100, 832)
		defer h.done()
		stats, err := h.precopy("a", storesync.PrecopyConfig{})
		if err != nil || stats.Skipped != storesync.SkippedNoMembers {
			t.Fatalf("before the tablespace exists: %+v, %v", stats, err)
		}
		a, stopA := h.start("a")
		defer stopA()
		waitRoster(t, a, 1)
		mustTx(t, a, Transaction{txPut("k", strings.Repeat("v", 64<<10))})
		b, stopB := h.start("b")
		waitRoster(t, a, 2)
		waitRoster(t, b, 2)

		// b stops and comes back before its name is dropped.
		stopB()
		time.Sleep(time.Second) // the simulated host frees its name
		stats, err = h.precopy("b", storesync.PrecopyConfig{})
		if err != nil || stats.Skipped != storesync.SkippedInRoster || len(stats.Rounds) != 0 {
			t.Fatalf("a node whose name is in the roster: %+v, %v", stats, err)
		}
		if left := beside(h.store("b")); len(left) != 0 {
			t.Fatalf("a skipped pre-copy left %v", left)
		}
		var path string
		_ = a.onLoop(t.Context(), func() { path = a.disk.path })
		if everInSnapshot(path) {
			t.Fatal("a member put its database into snapshot mode for a node that did not pre-copy")
		}
	})
}

// A node joins while a member is giving a pre-copy to some other node, so
// that the member's database is in snapshot mode. That member does not give
// its directory: closed in that mode, the directory is not the database.
// With nobody else to give one, the node is brought to the view's image
// record by record, by a member whose database stays open and in snapshot
// mode throughout. The pair then serves, and the member leaves the mode when
// its pre-copy is done, with everything in its store.
func TestJoinWhileAMemberGivesAPrecopy(t *testing.T) {
	defer runtime.GOMAXPROCS(runtime.GOMAXPROCS(1))
	synctest.Test(t, func(t *testing.T) {
		h := newPrecopyHarness(t, 101, 833)
		defer h.done()
		value := strings.Repeat("v", 50<<10)
		a, stopA := h.start("a")
		defer stopA()
		waitRoster(t, a, 1)
		for i := range 8 {
			mustTx(t, a, Transaction{txPut(fmt.Sprintf("key-%d", i), value)})
		}
		// As at the start of a round for some node that is pre-copying.
		if _, _, err := a.beginSnapshot(t.Context()); err != nil {
			t.Fatal(err)
		}
		handle, _, _ := state(t, a)
		mustTx(t, a, Transaction{txPut("in-snapshot-mode", "written before b joined")})

		b, stopB := h.start("b")
		defer stopB()
		waitRoster(t, a, 2)
		waitRoster(t, b, 2)
		if taken := h.taken(b); taken.from != "" {
			t.Fatalf("the node was given a store directory by %q, whose database was in snapshot mode", taken.from)
		}
		if db, frozen, failed := state(t, a); db != handle || !frozen || failed != nil {
			t.Fatalf("the member's database through the view change: same handle %t, in snapshot mode %t, error %v", db == handle, frozen, failed)
		}
		got := mustTx(t, b, Transaction{txGet("key-5"), txGet("in-snapshot-mode")})
		if got.Before[0] == nil || string(got.Before[0].Val) != value || got.Before[1] == nil || string(got.Before[1].Val) != "written before b joined" {
			t.Fatal("the node that joined does not hold what the member holds")
		}
		mustTx(t, b, Transaction{txPut("through-b", "while a was in snapshot mode")})
		if got := mustTx(t, a, Transaction{txGet("through-b")}); got.Before[0] == nil || string(got.Before[0].Val) != "while a was in snapshot mode" {
			t.Fatal("a write through the new member did not reach the member in snapshot mode")
		}

		// The pre-copy ends. The member is in ordinary mode, holding all of it.
		if err := a.endSnapshot(t.Context(), storesync.RemoveLog); err != nil {
			t.Fatal(err)
		}
		mustTx(t, a, Transaction{txPut("after", "the snapshot")})
		got = mustTx(t, b, Transaction{txGet("after"), txGet("in-snapshot-mode")})
		if got.Before[0] == nil || string(got.Before[0].Val) != "the snapshot" || got.Before[1] == nil {
			t.Fatal("the pair does not serve after the member left snapshot mode")
		}
		var path string
		_ = a.onLoop(t.Context(), func() { path = a.disk.path })
		if left := append(snapshotLeft(path), beside(path)...); len(left) != 0 {
			t.Fatalf("left in or beside the member's store: %v", left)
		}
		// And now it gives its directory again: a third node is given one.
		c, stopC := h.start("c")
		defer stopC()
		waitRoster(t, a, 3)
		waitRoster(t, c, 3)
		if taken := h.taken(c); taken.from == "" {
			t.Fatal("no member gave the third node its directory, though none was in snapshot mode")
		}
		if got := mustTx(t, c, Transaction{txGet("through-b")}); got.Before[0] == nil || string(got.Before[0].Val) != "while a was in snapshot mode" {
			t.Fatal("the third node does not hold what the members hold")
		}
	})
}
