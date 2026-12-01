//go:build synctest

package hermes

// Red integration tests for REVIEW.md findings that need real Tube membership
// and rpc25519 circuits. Expected to FAIL until the finding is fixed.
//
//	go test -tags synctest -count=1 -run '^TestReview' .

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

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
	m.Start()
	ctx, cancel := context.WithCancel(context.Background())
	s, err := Attach(ctx, m, 150*time.Millisecond)
	if err != nil {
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
