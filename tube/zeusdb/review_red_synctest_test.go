//go:build synctest

package zeusdb

// Regression test for REVIEW.md finding Z5. It needs real Tube membership.
// It was red on the reviewed tree and is green with the fix described there.
//
//	go test -tags synctest -count=1 -run '^TestReview' .

import (
	"context"
	"runtime"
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
