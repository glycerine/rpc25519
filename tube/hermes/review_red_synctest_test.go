//go:build synctest

package hermes

// Regression tests for REVIEW.md findings that need real Tube membership and
// rpc25519 circuits. Each was red on the reviewed tree and is green with the
// fix described there.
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

// startMemberSplit is startMember with the service context and the Tube
// member stopped separately, as an embedding application would hold them.
func startMemberSplit(t *testing.T, clus *tube.TubeCluster, name string) (s *Service, runDone <-chan error, cancelRun, stopMember func()) {
	t.Helper()
	cfg := *clus.Cfg
	cfg.MyName = name
	cfg.PeerServiceName = tube.TUBE_CLIENT
	cfg.ClockDriftBound = 500 * time.Millisecond
	m := tube.NewRMember(t.Name(), &cfg)
	m.TestingAmCzarCh = nil
	if err := m.StartAndWait(); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	s, err := Attach(ctx, m, ConfigHermes{Retry: 150 * time.Millisecond})
	if err != nil {
		cancel()
		m.Czar.Halt.RequestStop()
		<-m.Czar.Halt.Done.Chan
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- s.Run(ctx) }()
	return s, done, cancel, func() {
		cancel()
		m.Czar.Halt.RequestStop()
		<-m.Czar.Halt.Done.Chan
	}
}

// H8. When Service.Run returns, the replica is stopped for good (Attach
// refuses the same RMember again) but the RMember keeps renewing its
// membership. Hermes needs every roster member's ACK, so the dead replica
// blocks all writes until the czar drops it, and the czar drops it only
// after the member's goroutine happens to block on the 10-slot
// OperatingLeaseRenewCh that nobody drains any more.
func TestReviewH8_ExitedServiceLeavesRosterPromptly(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clus, _, _, _ := tube.SetupTestClusterWithCustomConfig(nil, t, 3, 0, 815)
		defer clus.Close()
		a, stopA := startMember(t, clus, "member-a")
		defer stopA()
		waitInstalled(t, a, 1)
		b, stopB := startMember(t, clus, "member-b")
		defer stopB()
		waitInstalled(t, a, 2)
		waitInstalled(t, b, 2)
		c, runDone, cancelRun, stopC := startMemberSplit(t, clus, "member-c")
		defer stopC()
		waitInstalled(t, a, 3)
		waitInstalled(t, b, 3)
		waitInstalled(t, c, 3)

		cancelRun()
		<-runDone
		gone := c.replica.id
		start := time.Now()
		// Member lease is 6s; allow that, clock drift, and generous slack.
		const bound = 10 * time.Second
		for a.replica.target().Members[gone] != "" {
			if waited := time.Since(start); waited > 2*time.Minute {
				t.Fatalf("the stopped replica was never removed from the roster")
			}
			time.Sleep(100 * time.Millisecond)
		}
		if waited := time.Since(start); waited > bound {
			t.Fatalf("a replica whose Service.Run had returned stayed in the roster for %v (bound %v); "+
				"no write could commit in that time", waited, bound)
		}
	})
}

// H9. circuitPeer.request closes and forgets the shared per-peer circuit
// whenever its context reports DeadlineExceeded. The context is derived from
// the caller's, so a client with a short deadline tears down the circuit that
// also carries INV, ACK and VAL to a perfectly healthy peer.
func TestReviewH9_CallerDeadlineMustNotCloseSharedCircuit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clus, _, _, _ := tube.SetupTestClusterWithCustomConfig(nil, t, 3, 0, 815)
		defer clus.Close()
		a, stopA := startMember(t, clus, "member-a")
		defer stopA()
		waitInstalled(t, a, 1)
		b, stopB := startMember(t, clus, "member-b")
		defer stopB()
		waitInstalled(t, a, 2)
		waitInstalled(t, b, 2)

		id := b.replica.id
		addr := a.replica.target().Routes[id]
		peer := a.transport
		warm, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		if _, done, err := peer.Call(warm, addr, id, Request{Key: "k", ID: 1}, nil); !done || err != nil {
			t.Fatalf("warm-up read: done=%t err=%v", done, err)
		}
		cancel()
		link, err := peer.link(t.Context(), id, addr)
		if err != nil {
			t.Fatal(err)
		}
		// The peer is healthy; only this caller is impatient.
		hurried, cancel := context.WithTimeout(t.Context(), time.Nanosecond*500)
		_, _, err = peer.Call(hurried, addr, id, Request{Key: "k", ID: 2}, nil)
		cancel()
		if err == nil {
			t.Skip("the reply beat a 500ns deadline; nothing to observe")
		}
		peer.mu.Lock()
		kept := peer.links[id] == link
		peer.mu.Unlock()
		if !kept {
			t.Fatalf("one caller's expired deadline (%v) closed the circuit shared with replication traffic", err)
		}
	})
}

// H10. One data member and its colocated Tube voter are cut off and never
// come back. The two survivors keep a Raft quorum and Tube removes the lost
// member, so they must form a two-member view and serve. The survivor that
// becomes czar does. The other one's Tube client has lost its Raft leader,
// and tubeStore.Load tries to recover with HelperFindLeader inside the same
// deadline as the failed read; the isolated voter consumes that deadline on
// every attempt. The replica never loads the activation record, never
// installs the view, and never ACKs, so no write can commit.
//
// ZeusDB hit the same failure and fixed it by probing each configured voter
// with its own bound (zeusdb/membership.go). zeusdb.TestNoHealPartition is
// the model for this test.
func TestReviewH10_SurvivorsRecoverWhileOneVoterStaysIsolated(t *testing.T) {
	defer runtime.GOMAXPROCS(runtime.GOMAXPROCS(1))
	synctest.Test(t, func(t *testing.T) {
		rpc.PrepareForSimnet(73, true)
		cfg := tube.NewTubeConfigTest(3, t.Name(), true)
		cfg.InitialSimnetScenario = 73
		cfg.RpcCfg.InitialSimnetScenario = 73
		clus, _, _, _ := tube.SetupTestClusterWithCustomConfig(cfg, t, 3, 0, 818)
		sim := cfg.RpcCfg.GetSimnet()
		defer func() { clus.Close(); <-sim.Halt.Done.Chan }()
		peers := make([]*Service, 3)
		for i := range peers {
			var stop func()
			peers[i], stop = startMemberWithConfig(t, *cfg, fmt.Sprintf("member-%d", i))
			defer stop()
		}
		for _, p := range peers {
			waitInstalled(t, p, 3)
		}
		a, b, c := peers[0], peers[1], peers[2]
		do := func(s *Service, q Request) (Result, error) {
			ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
			defer cancel()
			return s.Do(ctx, q)
		}
		if _, err := do(a, Request{Key: "x", ID: 1, Kind: Put, Write: Bytes("old")}); err != nil {
			t.Fatal(err)
		}
		// Isolate A and the Tube voter beside it. Nothing is healed below.
		if _, err := sim.AlterHost(a.member.TubeClient().MyPeer.BaseServerName, rpc.ISOLATE); err != nil {
			t.Fatal(err)
		}
		clus.IsolateNode(0)

		leasedPair := func(s *Service) bool {
			s.replica.mu.Lock()
			defer s.replica.mu.Unlock()
			return s.replica.open() && len(s.replica.data.Members) == 2
		}
		start := time.Now()
		for !(leasedPair(b) && leasedPair(c)) {
			if time.Since(start) > time.Minute {
				t.Fatalf("after one minute with a Raft quorum intact: member-1 serving=%t (last view change attempt: %v), member-2 serving=%t (last view change attempt: %v)",
					leasedPair(b), b.activationErr(), leasedPair(c), c.activationErr())
			}
			time.Sleep(100 * time.Millisecond)
		}
		if _, err := do(b, Request{Key: "x", ID: 2, Kind: Put, Write: Bytes("new")}); err != nil {
			t.Fatalf("write on the surviving pair: %v", err)
		}
		got, err := do(c, Request{Key: "x", ID: 3})
		if err != nil || got.Before == nil || string(got.Before.Value) != "new" {
			t.Fatalf("read on the surviving pair: %+v, %v", got.Before, err)
		}
	})
}

// T1, root cause. A non-czar member's membership loop calls
// TubeNode.closeAutoClientSockets after every heartbeat, once a second. That
// closes every auto-client connection on the member's rpc25519 server, and
// Hermes' outbound circuits ride on exactly those connections. So each
// second every non-czar replica lost all its outbound links: whatever INV,
// ACK, VAL or forwarded request was in flight on them was dropped and left
// to the retry timer, and the next send paid for a fresh dial. The flaky
// single-shot call in TestTubeMembershipAndActivation was a request that
// happened to be in flight when the heartbeat fired.
func TestReviewT1_MemberHeartbeatMustNotCloseHermesCircuits(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clus, _, _, _ := tube.SetupTestClusterWithCustomConfig(nil, t, 3, 0, 815)
		defer clus.Close()
		a, stopA := startMember(t, clus, "member-a") // first member: the czar
		defer stopA()
		waitInstalled(t, a, 1)
		b, stopB := startMember(t, clus, "member-b") // a plain member, with heartbeats
		defer stopB()
		waitInstalled(t, a, 2)
		waitInstalled(t, b, 2)

		id := a.replica.id
		addr := b.replica.target().Routes[id]
		peer := b.transport
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		if _, done, err := peer.Call(ctx, addr, id, Request{Key: "k", ID: 1}, nil); !done || err != nil {
			t.Fatalf("warm-up read: done=%t err=%v", done, err)
		}
		cancel()
		link, err := peer.link(t.Context(), id, addr)
		if err != nil {
			t.Fatal(err)
		}

		// Nothing happens for five heartbeats: no faults, no traffic.
		time.Sleep(5 * time.Second)

		why, halted := link.ckt.Halt.ReqStop.Reason()
		peer.mu.Lock()
		kept := peer.links[id] == link
		peer.mu.Unlock()
		if halted || !kept {
			t.Fatalf("an idle Hermes circuit from a healthy member to a healthy member was torn down within five seconds (halted=%t, still registered=%t): %v", halted, kept, why)
		}
	})
}

// T1, second half, was a test that no manifest read fails while a member
// joins a healthy cluster: the heartbeat used to close the Raft connection
// under a replica that reread the activation record on every retry tick.
// Hermes no longer reads anything from Raft (H11), so there is nothing left
// for that test to count. TestReviewH11_HermesCallsNoTubeKeyOperation keeps
// it that way, and the test below keeps the connection open for the czar.

// T1, the policy that replaced the heartbeat-time close. A member keeps its
// connections to the Raft cluster, the leader's among them, for as long as
// it lives: it needs the leader to elect a new czar when the current one is
// lost. Nothing may take them away from a member that is merely idle. Before
// the fix a settled non-czar member held none.
func TestReviewT1_IdleMemberKeepsItsRaftConnections(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clus, _, leader, _ := tube.SetupTestClusterWithCustomConfig(nil, t, 3, 0, 815)
		defer clus.Close()
		a, stopA := startMember(t, clus, "member-a")
		defer stopA()
		waitInstalled(t, a, 1)
		b, stopB := startMember(t, clus, "member-b") // a plain member
		defer stopB()
		waitInstalled(t, a, 2)
		waitInstalled(t, b, 2)

		raft := func() map[string]bool {
			held := map[string]bool{}
			list, _ := b.member.TubeClient().Srv.AutoClients()
			for _, c := range list {
				if strings.Contains(c.RemoteAddr(), "srv_node_") {
					held[c.RemoteAddr()] = true
				}
			}
			return held
		}
		before := raft()
		time.Sleep(30 * time.Second) // thirty member heartbeats, nothing else
		after := raft()
		leaderAddr := fmt.Sprintf("simnet://srv_node_%d", leader)
		if !after[leaderAddr] {
			t.Fatalf("an idle member lost its connection to the Raft leader %s; before: %v, after 30 s: %v", leaderAddr, before, after)
		}
		if len(after) < len(before) {
			t.Fatalf("an idle member's Raft connections were closed under it; before: %v, after 30 s: %v", before, after)
		}
	})
}

// h11Cluster starts members whose stores are directories of their own.
func h11Cluster(t *testing.T, seed int64, cluster int) (start func(name string) (*Service, func()), done func()) {
	t.Helper()
	base := t.TempDir()
	rpc.PrepareForSimnet(seed, true)
	cfg := tube.NewTubeConfigTest(3, t.Name(), true)
	cfg.InitialSimnetScenario = seed
	cfg.RpcCfg.InitialSimnetScenario = seed
	clus, _, _, _ := tube.SetupTestClusterWithCustomConfig(cfg, t, 3, 0, cluster)
	sim := cfg.RpcCfg.GetSimnet()
	start = func(name string) (*Service, func()) {
		t.Helper()
		t.Setenv("HERMES_DATA_DIR", filepath.Join(base, "hermes-"+name))
		c := *cfg
		c.NoDisk = false
		c.DataDir = filepath.Join(base, fmt.Sprintf("tube-%s-%d", name, time.Now().UnixNano()))
		return startMemberWithConfig(t, c, name)
	}
	return start, func() { clus.Close(); <-sim.Halt.Done.Chan }
}

func h11Do(t *testing.T, s *Service, q Request) Result {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	got, err := s.Do(ctx, q)
	if err != nil {
		t.Fatalf("%s: %+v: %v", s.replica.id, q.Key, err)
	}
	return got
}

// H11, with real Tube membership. The state of every key used to go through
// Raft at every view change, in one Tube value. Now nothing of the datastore
// goes through Raft: members that hold the previous view change only the
// keys they differ on, and a member that has to be given the store takes its
// directory from a peer.
//
// The store here is 3 MiB, more than twice the largest message. It goes
// through two joins, a write in the larger view, the loss of the member that
// founded the tablespace (which was also the czar), and a restart of a
// survivor on its own store.
func TestReviewH11_LargeDatastoreSurvivesViewChangesWithoutRaft(t *testing.T) {
	defer runtime.GOMAXPROCS(runtime.GOMAXPROCS(1))
	synctest.Test(t, func(t *testing.T) {
		start, done := h11Cluster(t, 93, 825)
		defer done()
		const records, size = 30, 100 << 10
		value := func(i int) string { return fmt.Sprintf("%03d", i) + strings.Repeat("v", size-3) }
		id := uint64(0)
		put := func(s *Service, key, v string) {
			id++
			h11Do(t, s, Request{Key: key, ID: id, Kind: Put, Write: Bytes(v)})
		}
		whole := func(s *Service, extra map[string]string) {
			t.Helper()
			for i := range records {
				id++
				got := h11Do(t, s, Request{Key: fmt.Sprintf("key-%03d", i), ID: id})
				if got.Before == nil || string(got.Before.Value) != value(i) {
					t.Fatalf("%s lost key-%03d", s.replica.id, i)
				}
			}
			for k, v := range extra {
				id++
				if got := h11Do(t, s, Request{Key: k, ID: id}); got.Before == nil || string(got.Before.Value) != v {
					t.Fatalf("%s holds %q=%v, want %q", s.replica.id, k, got.Before, v)
				}
			}
		}

		a, stopA := start("a")
		defer stopA()
		waitInstalled(t, a, 1)
		for i := range records {
			put(a, fmt.Sprintf("key-%03d", i), value(i))
		}

		// Two members join. Each is given the founder's store directory.
		b, stopB := start("b")
		defer stopB()
		waitInstalled(t, a, 2)
		waitInstalled(t, b, 2)
		c, stopC := start("c")
		defer stopC()
		for _, s := range []*Service{a, b, c} {
			waitInstalled(t, s, 3)
		}
		whole(c, nil)
		for _, s := range []*Service{b, c} {
			s.replica.mu.Lock()
			from := s.replica.lastSync.from
			s.replica.mu.Unlock()
			if from == "" {
				t.Fatalf("%s joined without directory sync", s.replica.id)
			}
		}
		put(b, "in-three", "written by b")

		// The founder, which is the czar, is lost. b and c each hold the
		// store: they carry on from what they have and write nothing.
		stopA()
		waitInstalled(t, b, 2)
		waitInstalled(t, c, 2)
		for _, s := range []*Service{b, c} {
			s.replica.mu.Lock()
			stats := s.replica.disk.lastInstall
			s.replica.mu.Unlock()
			if stats.written != 0 || stats.removed != 0 {
				t.Fatalf("%s holds the store and, to carry on without the founder, wrote %d keys and removed %d", s.replica.id, stats.written, stats.removed)
			}
		}
		whole(b, map[string]string{"in-three": "written by b"})
		put(c, "in-two", "written by c")

		// c restarts on its own store, soon enough that its node is never
		// dropped from the roster.
		stopC()
		time.Sleep(time.Second) // the simulated host frees its name
		again, stopAgain := start("c")
		defer stopAgain()
		waitInstalled(t, again, 2)
		whole(again, map[string]string{"in-three": "written by b", "in-two": "written by c"})
	})
}

// A node that restarts on a store that is nearly current is caught up by
// directory sync: its directory is brought to that of a member that has
// installed the view, by jsync, called through its API, and only the chunks
// that differ cross the network. Here the store is 2 MiB and two keys of
// 100 KiB change while the node is away.
func TestDirectorySyncSendsOnlyWhatDiffers(t *testing.T) {
	defer runtime.GOMAXPROCS(runtime.GOMAXPROCS(1))
	synctest.Test(t, func(t *testing.T) {
		start, done := h11Cluster(t, 94, 826)
		defer done()
		taken := func(s *Service) syncStats {
			s.replica.mu.Lock()
			defer s.replica.mu.Unlock()
			return s.replica.lastSync
		}
		const records, size = 20, 100 << 10
		value := func(fill string) string { return strings.Repeat(fill, size) }
		id := uint64(0)
		put := func(s *Service, key, v string) {
			id++
			h11Do(t, s, Request{Key: key, ID: id, Kind: Put, Write: Bytes(v)})
		}
		get := func(s *Service, key string) string {
			id++
			got := h11Do(t, s, Request{Key: key, ID: id})
			if got.Before == nil {
				return ""
			}
			return string(got.Before.Value)
		}

		a, stopA := start("a")
		defer stopA()
		waitInstalled(t, a, 1)
		for i := range records {
			put(a, fmt.Sprintf("key-%03d", i), value("v"))
		}

		// A new member has nothing: the whole store is sent.
		b, stopB := start("b")
		waitInstalled(t, a, 2)
		waitInstalled(t, b, 2)
		first := taken(b)
		if first.from != a.replica.id || first.bytes < records*size {
			t.Fatalf("a new member was given %d bytes by %q; want the %d-byte store from %s by directory sync", first.bytes, first.from, records*size, a.replica.id)
		}
		if get(b, "key-007") != value("v") {
			t.Fatal("the new member does not hold the store")
		}

		// The member goes away and its node is dropped. Two keys change.
		stopB()
		waitInstalled(t, a, 1)
		put(a, "key-003", value("w"))
		put(a, "new", value("n"))
		time.Sleep(time.Second) // the simulated host frees its name

		// It comes back on its old directory.
		back, stopBack := start("b")
		defer stopBack()
		waitInstalled(t, a, 2)
		waitInstalled(t, back, 2)
		second := taken(back)
		if second.from != a.replica.id {
			t.Fatalf("the returning member was not brought up by directory sync (from %q)", second.from)
		}
		if second.bytes > first.bytes/3 {
			t.Fatalf("the returning member lacked 2 of %d keys and was sent %d bytes; the whole store was %d", records, second.bytes, first.bytes)
		}
		t.Logf("whole store: %d bytes sent; catching up after two keys changed: %d bytes sent", first.bytes, second.bytes)
		if get(back, "key-003") != value("w") || get(back, "new") != value("n") || get(back, "key-019") != value("v") {
			t.Fatal("the returning member does not hold the current store")
		}
		put(back, "after", "rejoin")
		if get(a, "after") != "rejoin" {
			t.Fatal("a write through the returning member did not reach the other")
		}
	})
}
