//go:build !synctest

package zeusdb

import (
	"encoding/binary"
	"fmt"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/glycerine/rpc25519/tube"
	"github.com/glycerine/rpc25519/tube/dbclient"
)

// BenchmarkReviewPutPerReplica is BenchmarkTransactions/Put with one change:
// the clients are spread over the three data replicas instead of all dialing
// the directory driver. Every client still writes only its own key, so after
// the first write per key no transaction needs an ownership transfer. The
// third case adds exactly one transaction that does need one, early in the
// run. It accompanies finding Z1 in REVIEW.md: compare handoffs/txn.
//
//	go test -run '^$' -bench '^BenchmarkReviewPutPerReplica$' -benchtime=3s -count=3
func BenchmarkReviewPutPerReplica(b *testing.B) {
	const replicas = 3
	base := b.TempDir()
	b.Setenv("ZDB_PAXOS_DATA_DIR", base)
	b.Setenv("RPC25519_SERVER_DATA_DIR", base)
	b.Setenv("XDG_CONFIG_HOME", base)
	b.Setenv("ZEUSDB_DATA_DIR", "")
	cfg := tube.NewTubeConfigTest(replicas, b.Name(), false)
	cluster, _, _, _ := tube.SetupTestClusterWithCustomConfig(cfg, b, replicas, 0, 0)
	b.Cleanup(cluster.Close)

	peers := make([]*Service, replicas)
	for i := range peers {
		memberCfg := *cfg
		memberCfg.NoDisk = false
		memberCfg.DataDir = filepath.Join(base, fmt.Sprintf("data-%d", i))
		memberCfg.RpcCfg = cfg.RpcCfg.CloneForNewServer()
		peer, stop := startMemberWithConfig(b, memberCfg, fmt.Sprintf("member-%d", i), 150*time.Millisecond)
		b.Cleanup(stop)
		peers[i] = peer
	}
	for _, peer := range peers {
		waitRoster(b, peer, replicas)
	}
	for _, tc := range []struct {
		name            string
		spread, trigger bool
		clients         int
	}{
		{"3ClientsOnDriver", false, false, 3},
		{"3ClientsOnePerReplica", true, false, 3},
		{"3ClientsOnePerReplicaAfterOneTransfer", true, true, 3},
	} {
		b.Run(tc.name, func(b *testing.B) {
			clients := make([]*dbclient.Client, tc.clients)
			requests := make([]dbclient.Request, tc.clients)
			payloads := make([][]byte, tc.clients)
			for i := range clients {
				at := peers[0]
				if tc.spread {
					at = peers[i%replicas]
				}
				client, err := dbclient.Dial(b.Context(), cfg.RpcCfg, dbclient.Zeus, at.member.TubeClient().GetMyPeerDetail().URL)
				if err != nil {
					b.Fatal(err)
				}
				b.Cleanup(client.Close)
				clients[i] = client
				payloads[i] = make([]byte, 64)
				key := fmt.Sprintf("%s-%d", tc.name, i)
				requests[i].Ops = []dbclient.Op{{Kind: "put", Key: key, Value: &dbclient.Record{Val: payloads[i], Vtyp: 7}}}
				if reply, err := client.Execute(b.Context(), requests[i]); err != nil || !reply.Applied {
					b.Fatalf("seed client %d: applied=%t err=%v", i, reply.Applied, err)
				}
			}
			var before uint64
			_ = peers[0].onLoop(b.Context(), func() { before = peers[0].m.directive })

			b.ResetTimer()
			var workers sync.WaitGroup
			for i, client := range clients {
				workers.Go(func() {
					var previous uint64
					for n := i; n < b.N; n += tc.clients {
						if tc.trigger && i == 1 && previous == 2 {
							// One write to a key this replica does not own yet.
							fresh := dbclient.Request{Ops: []dbclient.Op{{Kind: "put", Key: fmt.Sprintf("%s-fresh-%d", tc.name, b.N), Value: &dbclient.Record{Val: []byte("x"), Vtyp: 7}}}}
							if reply, err := client.Execute(b.Context(), fresh); err != nil || !reply.Applied {
								b.Errorf("transfer: applied=%t err=%v", reply.Applied, err)
								return
							}
						}
						binary.LittleEndian.PutUint64(payloads[i], previous+1)
						reply, err := client.Execute(b.Context(), requests[i])
						if err != nil || !reply.Applied {
							b.Errorf("client %d: applied=%t err=%v", i, reply.Applied, err)
							return
						}
						previous++
					}
				})
			}
			workers.Wait()
			b.StopTimer()
			var after uint64
			_ = peers[0].onLoop(b.Context(), func() { after = peers[0].m.directive })
			if !b.Failed() {
				b.ReportMetric(float64(b.N)/b.Elapsed().Seconds(), "txn/s")
				b.ReportMetric(float64(after-before)/float64(phases)/float64(b.N), "handoffs/txn")
			}
		})
	}
}
