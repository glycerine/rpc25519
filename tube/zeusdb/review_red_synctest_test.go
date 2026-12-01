//go:build synctest

package zeusdb

// Regression test for REVIEW.md finding Z5. It needs real Tube membership.
// It was red on the reviewed tree and is green with the fix described there.
//
//	go test -tags synctest -count=1 -run '^TestReview' .

import (
	"context"
	"fmt"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	rpc "github.com/glycerine/rpc25519"
	"github.com/glycerine/rpc25519/tube"
)

// Z5. When Service.Run returns, the data plane is closed for good (Attach
// refuses the same RMember again) but the RMember keeps renewing its
// membership. ZeusDB publishes only after every roster member has installed
// a slot, so the departed replica blocks every write until the czar drops it,
// and the czar drops it only after the member's goroutine happens to block on
// the 10-slot OperatingLeaseRenewCh that nobody drains any more.
//
// Hermes has the same defect (H8 in ../hermes/REVIEW.md).
func TestReviewZ5_ExitedServiceLeavesRosterPromptly(t *testing.T) {
	defer runtime.GOMAXPROCS(runtime.GOMAXPROCS(1))
	synctest.Test(t, func(t *testing.T) {
		rpc.PrepareForSimnet(73, true)
		cfg := tube.NewTubeConfigTest(3, t.Name(), true)
		cfg.InitialSimnetScenario = 73
		cfg.RpcCfg.InitialSimnetScenario = 73
		clus, _, _, _ := tube.SetupTestClusterWithCustomConfig(cfg, t, 3, 0, 818)
		sim := cfg.RpcCfg.GetSimnet()
		defer func() { clus.Close(); <-sim.Halt.Done.Chan }()

		a, stopA := startMember(t, *cfg, "member-0")
		defer stopA()
		b, stopB := startMember(t, *cfg, "member-1")
		defer stopB()

		// The third member's service and its Tube member are stopped
		// separately, as an embedding application would hold them.
		mcfg := *cfg
		mcfg.MyName = "member-2"
		mcfg.PeerServiceName = tube.TUBE_CLIENT
		mcfg.ClockDriftBound = 500 * time.Millisecond
		m := tube.NewRMember(t.Name(), &mcfg)
		m.TestingAmCzarCh = nil
		if err := m.StartAndWait(); err != nil {
			t.Fatal(err)
		}
		defer func() {
			m.Czar.Halt.RequestStop()
			<-m.Czar.Halt.Done.Chan
		}()
		runCtx, cancelRun := context.WithCancel(context.Background())
		defer cancelRun()
		c, err := Attach(runCtx, m, ConfigZeus{Retry: 100 * time.Millisecond})
		if err != nil {
			t.Fatal(err)
		}
		runDone := make(chan error, 1)
		go func() { runDone <- c.Run(runCtx) }()

		for _, p := range []*Service{a, b, c} {
			waitRoster(t, p, 3)
		}
		mustTx(t, a, Transaction{txPut("x", "before")})

		cancelRun()
		<-runDone
		start := time.Now()
		// Member lease is 6s; allow that, clock drift, and generous slack.
		const bound = 10 * time.Second
		for {
			listed := false
			if err := a.onLoop(t.Context(), func() { listed = a.observed != nil && a.observed.Members[c.id] != "" }); err != nil {
				t.Fatal(err)
			}
			if !listed {
				break
			}
			if time.Since(start) > 2*time.Minute {
				t.Fatal("the stopped replica was never removed from the roster")
			}
			time.Sleep(100 * time.Millisecond)
		}
		if waited := time.Since(start); waited > bound {
			t.Fatalf("a replica whose Service.Run had returned stayed in the roster for %v (bound %v); no write could publish in that time", waited, bound)
		}
	})
}

// Z8, with real Tube membership. The whole database used to go through Raft
// at every view change, in one Tube value: a database of about 0.6 MB could
// never complete its next view change, and the tablespace was gone for good.
// Now nothing of the database goes through Raft, a view change between
// members that hold the store moves only what one of them lacks, and a new
// member copies the store from a peer a page at a time.
//
// The store here is 3 MiB: five times what used to fit, and more than twice
// the largest message. It goes through a join, a write in the larger view,
// the loss of the member that founded the tablespace (which was also the
// czar), and a restart of a survivor on its own store.
func TestReviewZ8_LargeDatabaseSurvivesViewChangesWithoutRaft(t *testing.T) {
	defer runtime.GOMAXPROCS(runtime.GOMAXPROCS(1))
	base := t.TempDir()
	synctest.Test(t, func(t *testing.T) {
		rpc.PrepareForSimnet(91, true)
		cfg := tube.NewTubeConfigTest(3, t.Name(), true)
		cfg.InitialSimnetScenario = 91
		cfg.RpcCfg.InitialSimnetScenario = 91
		clus, _, _, _ := tube.SetupTestClusterWithCustomConfig(cfg, t, 3, 0, 823)
		sim := cfg.RpcCfg.GetSimnet()
		defer func() { clus.Close(); <-sim.Halt.Done.Chan }()

		// Each member has its own store on disk, so that one can restart on it.
		start := func(name string) (*Service, func()) {
			t.Helper()
			t.Setenv("ZEUSDB_DATA_DIR", filepath.Join(base, "zeus-"+name))
			c := *cfg
			c.NoDisk = false
			c.DataDir = filepath.Join(base, fmt.Sprintf("tube-%s-%d", name, time.Now().UnixNano()))
			return startMember(t, c, name)
		}
		a, stopA := start("a")
		defer stopA()
		waitRoster(t, a, 1)

		const records, size = 30, 100 << 10
		value := func(i int) string { return fmt.Sprintf("%03d", i) + strings.Repeat("v", size-3) }
		for i := range records {
			mustTx(t, a, Transaction{txPut(fmt.Sprintf("key-%03d", i), value(i))})
		}
		whole := func(s *Service, extra map[string]string) {
			t.Helper()
			for i := range records {
				got := mustTx(t, s, Transaction{txGet(fmt.Sprintf("key-%03d", i))})
				if got.Before[0] == nil || string(got.Before[0].Val) != value(i) {
					t.Fatalf("%s lost key-%03d", s.id, i)
				}
			}
			for k, v := range extra {
				if got := mustTx(t, s, Transaction{txGet(k)}); got.Before[0] == nil || string(got.Before[0].Val) != v {
					t.Fatalf("%s holds %q=%v, want %q", s.id, k, got.Before[0], v)
				}
			}
		}

		// Two members join. Each has to be given the store.
		b, stopB := start("b")
		defer stopB()
		waitRoster(t, a, 2)
		waitRoster(t, b, 2)
		c, stopC := start("c")
		defer stopC()
		for _, s := range []*Service{a, b, c} {
			waitRoster(t, s, 3)
		}
		whole(c, nil)
		// Both were given the founder's store directory, not its records.
		for _, s := range []*Service{b, c} {
			var from string
			_ = s.onLoop(t.Context(), func() { from = s.lastSync.from })
			if from == "" {
				t.Fatalf("%s joined without directory sync", s.id)
			}
		}
		mustTx(t, b, Transaction{txPut("in-three", "written by b")})

		// The founder, which is the czar, is lost. b and c each hold the
		// store: they carry on from what they have.
		before := map[*Service]int{}
		for _, s := range []*Service{b, c} {
			_ = s.onLoop(t.Context(), func() { before[s] = s.disk.syncs })
		}
		stopA()
		waitRoster(t, b, 2)
		waitRoster(t, c, 2)
		for _, s := range []*Service{b, c} {
			var stats installStats
			_ = s.onLoop(t.Context(), func() { stats = s.disk.lastInstall })
			if stats.written != 0 || stats.removed != 0 || stats.kept != 0 {
				t.Fatalf("%s holds the store and, to carry on without the founder, wrote %d records, removed %d and compared %d",
					s.id, stats.written, stats.removed, stats.kept)
			}
		}
		whole(b, map[string]string{"in-three": "written by b"})
		mustTx(t, c, Transaction{txPut("in-two", "written by c")})

		// c restarts on its own store, soon enough that its node is never
		// dropped from the roster.
		stopC()
		time.Sleep(time.Second) // the simulated host frees its name
		again, stopAgain := start("c")
		defer stopAgain()
		for range 600 {
			var ready bool
			_ = again.onLoop(t.Context(), func() { ready = again.leased() && again.m.ready() && len(again.m.ids) == 2 })
			if ready {
				break
			}
			time.Sleep(100 * time.Millisecond)
		}
		waitRoster(t, again, 2)
		whole(again, map[string]string{"in-three": "written by b", "in-two": "written by c"})
	})
}

// A node that restarts on a store that is nearly current is caught up by
// directory sync: its directory is brought to the image of a member that has
// installed the view, by jsync, called through its API, and only the chunks
// that differ cross the network. Here the store is 2 MiB and two records of
// 100 KiB change while the node is away.
func TestDirectorySyncSendsOnlyWhatDiffers(t *testing.T) {
	defer runtime.GOMAXPROCS(runtime.GOMAXPROCS(1))
	base := t.TempDir()
	synctest.Test(t, func(t *testing.T) {
		rpc.PrepareForSimnet(92, true)
		cfg := tube.NewTubeConfigTest(3, t.Name(), true)
		cfg.InitialSimnetScenario = 92
		cfg.RpcCfg.InitialSimnetScenario = 92
		clus, _, _, _ := tube.SetupTestClusterWithCustomConfig(cfg, t, 3, 0, 824)
		sim := cfg.RpcCfg.GetSimnet()
		defer func() { clus.Close(); <-sim.Halt.Done.Chan }()
		start := func(name string) (*Service, func()) {
			t.Helper()
			t.Setenv("ZEUSDB_DATA_DIR", filepath.Join(base, "zeus-"+name))
			c := *cfg
			c.NoDisk = false
			c.DataDir = filepath.Join(base, fmt.Sprintf("tube-%s-%d", name, time.Now().UnixNano()))
			return startMember(t, c, name)
		}
		taken := func(s *Service) syncStats {
			t.Helper()
			var got syncStats
			if err := s.onLoop(t.Context(), func() { got = s.lastSync }); err != nil {
				t.Fatal(err)
			}
			return got
		}
		const records, size = 20, 100 << 10
		value := func(fill string) string { return strings.Repeat(fill, size) }

		a, stopA := start("a")
		defer stopA()
		waitRoster(t, a, 1)
		for i := range records {
			mustTx(t, a, Transaction{txPut(fmt.Sprintf("key-%03d", i), value("v"))})
		}

		// A new member has nothing: the whole store is sent.
		b, stopB := start("b")
		waitRoster(t, a, 2)
		waitRoster(t, b, 2)
		first := taken(b)
		if first.from != a.id || first.bytes < records*size {
			t.Fatalf("a new member was given %d bytes by %q; want the %d-byte store from %s by directory sync", first.bytes, first.from, records*size, a.id)
		}
		if got := mustTx(t, b, Transaction{txGet("key-007")}); got.Before[0] == nil || string(got.Before[0].Val) != value("v") {
			t.Fatal("the new member does not hold the store")
		}

		// The member goes away and its node is dropped. Two records change.
		stopB()
		waitRoster(t, a, 1)
		mustTx(t, a, Transaction{txPut("key-003", value("w"))})
		mustTx(t, a, Transaction{txPut("new", value("n")), {Kind: Delete, Key: "key-005"}})
		time.Sleep(time.Second) // the simulated host frees its name

		// It comes back on its old directory.
		back, stopBack := start("b")
		defer stopBack()
		waitRoster(t, a, 2)
		waitRoster(t, back, 2)
		second := taken(back)
		if second.from != a.id {
			t.Fatalf("the returning member was not brought up by directory sync (from %q)", second.from)
		}
		if second.bytes > first.bytes/3 {
			t.Fatalf("the returning member lacked 2 of %d records and was sent %d bytes; the whole store was %d",
				records, second.bytes, first.bytes)
		}
		t.Logf("whole store: %d bytes sent; catching up after two records changed: %d bytes sent", first.bytes, second.bytes)
		got := mustTx(t, back, Transaction{txGet("key-003"), txGet("new"), txGet("key-005"), txGet("key-019")})
		if string(got.Before[0].Val) != value("w") || string(got.Before[1].Val) != value("n") || got.Before[2] != nil || string(got.Before[3].Val) != value("v") {
			t.Fatal("the returning member does not hold the current store")
		}
		// And the pair works.
		mustTx(t, back, Transaction{txPut("after", "rejoin")})
		if got := mustTx(t, a, Transaction{txGet("after")}); got.Before[0] == nil || string(got.Before[0].Val) != "rejoin" {
			t.Fatal("a write through the returning member did not reach the other")
		}
	})
}
