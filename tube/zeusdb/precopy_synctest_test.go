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

func beside(dir string) []string {
	left, _ := filepath.Glob(dir + ".*")
	return left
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
// transactions throughout, closing its database only for the snapshots. The
// node's own store is not touched. When the node joins, the view change
// gives it the store directory as it would any new member, but the push
// starts from the pre-copy and sends what changed since, not the store.
//
// The slots that the giver accepted before its snapshots have long been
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
		stats, err := h.precopy("b", storesync.PrecopyConfig{Rounds: 3, Settle: 64 << 10})
		close(stop)
		during := <-written
		if err != nil {
			t.Fatal(err)
		}
		if stats.Skipped != "" || len(stats.Rounds) == 0 {
			t.Fatalf("no pre-copy was made: %+v", stats)
		}
		for i, r := range stats.Rounds {
			t.Logf("round %d: %d bytes sent; the giver's database was closed for %v to snapshot %d files, %d bytes (%d cloned)",
				i+1, r.Sent, r.Snapshot.Paused, r.Snapshot.Files, r.Snapshot.Bytes, r.Snapshot.Cloned)
		}
		whole := stats.Rounds[0].Sent
		if whole < records*size || stats.Rounds[0].From != a.id {
			t.Fatalf("the first round sent %d bytes from %q; want the %d-byte store from %s", whole, stats.Rounds[0].From, records*size, a.id)
		}
		if during == 0 {
			t.Fatal("no transaction was answered while the node pre-copied")
		}
		t.Logf("%d transactions were answered while the node pre-copied", during)

		// Nothing changed for the members.
		var after tube.RMVersionTuple
		var members int
		var snapshot storesync.SnapshotStats
		var serving bool
		var failed error
		var path string
		_ = a.onLoop(t.Context(), func() {
			after, members = a.m.roster.View, len(a.m.ids)
			snapshot, serving, failed, path = a.lastSnapshot, a.leased(), a.fatal(), a.disk.path
		})
		if !after.VersionEqual(&before) || members != 1 {
			t.Fatalf("the roster changed while a node pre-copied: %v with %d members, was %v", after.Short(), members, before.Short())
		}
		if snapshot.Files == 0 || !serving || failed != nil {
			t.Fatalf("the giver after the pre-copy: snapshot %+v, serving %t, error %v", snapshot, serving, failed)
		}
		if left := beside(path); len(left) != 0 {
			t.Fatalf("left beside the giver's store: %v", left)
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
		var gave int
		_ = a.onLoop(t.Context(), func() { gave = a.lastSnapshot.Files })
		if gave != 0 {
			t.Fatal("a member made a snapshot for a node that did not pre-copy")
		}
	})
}

// A snapshot can keep the giver's database closed for a long time: where the
// filesystem cannot clone, for as long as it takes to copy the store. The
// giver answers nothing meanwhile, but it must keep its seat. An RMember
// stops its heartbeats once ten of its grants have not been taken, which is
// about ten seconds; the czar then drops the member, or, if the member is the
// czar, its lease runs out. Here the database is closed for a minute.
// Without storesync.HoldUpcalls the roster changes under the giver; with it,
// nothing but the wait is seen.
func TestLongSnapshotKeepsTheGiverInTheRoster(t *testing.T) {
	defer runtime.GOMAXPROCS(runtime.GOMAXPROCS(1))
	synctest.Test(t, func(t *testing.T) {
		h := newPrecopyHarness(t, 101, 833)
		defer h.done()
		a, stopA := h.start("a")
		defer stopA()
		waitRoster(t, a, 1)
		mustTx(t, a, Transaction{txPut("k", strings.Repeat("v", 64<<10))})
		b, stopB := h.start("b")
		defer stopB()
		waitRoster(t, a, 2)
		waitRoster(t, b, 2)
		view := func(s *Service) (v tube.RMVersionTuple, members int) {
			_ = s.onLoop(t.Context(), func() {
				if s.observed != nil {
					v, members = s.observed.View, len(s.observed.Members)
				}
			})
			return
		}
		before, _ := view(a)

		const closed = time.Minute
		for _, s := range []*Service{a, b} {
			_ = s.onLoop(t.Context(), func() { s.whileClosed = func() { time.Sleep(closed) } })
		}
		stats, err := h.precopy("c", storesync.PrecopyConfig{Rounds: 1})
		if err != nil || len(stats.Rounds) != 1 {
			t.Fatalf("pre-copy from a member whose snapshot takes long: %+v, %v", stats, err)
		}
		if paused := stats.Rounds[0].Snapshot.Paused; paused < closed {
			t.Fatalf("the giver's database was closed for %v; the test meant %v", paused, closed)
		}
		// The roster is as it was, at both members, and stays so past the
		// leases that would have run out.
		time.Sleep(20 * time.Second)
		for _, s := range []*Service{a, b} {
			if after, members := view(s); !after.VersionEqual(&before) || members != 2 {
				t.Fatalf("the roster at %s changed while a member's database was closed for a snapshot: %v with %d members, was %v",
					s.id, after.Short(), members, before.Short())
			}
		}
		// And the pair serves.
		waitRoster(t, a, 2)
		waitRoster(t, b, 2)
		mustTx(t, a, Transaction{txPut("after", "the long snapshot")})
		if got := mustTx(t, b, Transaction{txGet("after")}); got.Before[0] == nil || string(got.Before[0].Val) != "the long snapshot" {
			t.Fatal("the members do not serve after a long snapshot")
		}
	})
}
