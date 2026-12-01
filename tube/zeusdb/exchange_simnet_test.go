//go:build synctest

package zeusdb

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

func TestTransactionsBetweenRepairTicks(t *testing.T) {
	defer runtime.GOMAXPROCS(runtime.GOMAXPROCS(1))
	synctest.Test(t, func(t *testing.T) {
		rpc.PrepareForSimnet(73, true)
		cfg := tube.NewTubeConfigTest(3, t.Name(), true)
		cfg.InitialSimnetScenario, cfg.RpcCfg.InitialSimnetScenario = 73, 73
		cluster, _, _, _ := tube.SetupTestClusterWithCustomConfig(cfg, t, 3, 0, 818)
		sim := cfg.RpcCfg.GetSimnet()
		defer func() { cluster.Close(); <-sim.Halt.Done.Chan }()
		const repair = time.Second
		var peers []*Service
		for i := range 3 {
			s, stop := startMemberWithConfig(t, *cluster.Cfg, fmt.Sprintf("member-%d", i), repair)
			defer stop()
			peers = append(peers, s)
		}
		for _, s := range peers {
			waitRoster(t, s, len(peers))
		}

		// Transfer the same keys between writers, then read them at another
		// member. Every handoff, commit and validation shares one deadline.
		ctx, cancel := context.WithTimeout(t.Context(), 3*repair/4)
		defer cancel()
		for i := range 3 {
			value := fmt.Sprint(i)
			res, err := peers[i].Transact(ctx, Transaction{txPut("x", value), txPut("y", value)})
			if err != nil || !res.Applied {
				t.Fatalf("write %d: applied=%t, err=%v", i, res.Applied, err)
			}
			read, err := peers[(i+1)%len(peers)].Transact(ctx, Transaction{txGet("x"), txGet("y")})
			if err != nil || !read.Applied || len(read.Before) != 2 || !matchesPayload(read.Before[0], word(value)) || !matchesPayload(read.Before[1], word(value)) {
				t.Fatalf("read after write %d: %+v, err=%v", i, read, err)
			}
		}
	})
}
