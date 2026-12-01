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
	"runtime"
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
				_, _, loadB := b.store.Load(context.Background())
				_, _, loadC := c.store.Load(context.Background())
				t.Fatalf("after one minute with a Raft quorum intact: member-1 serving=%t (manifest read: %v), member-2 serving=%t (manifest read: %v)",
					leasedPair(b), loadB, leasedPair(c), loadC)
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
