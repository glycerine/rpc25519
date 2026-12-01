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

// BenchmarkTransactions measures acknowledged client requests over persistent
// rpc25519 loopback TCP circuits to three disk-backed data replicas. Each
// client repeatedly accesses its own seeded keys with 64-byte typed values
// through the same data replica. The three Tube membership voters run in memory.
// From this package directory:
//
//	go test -run '^$' -bench '^BenchmarkTransactions$' -benchtime=3s -count=3
func BenchmarkTransactions(b *testing.B) { benchmarkTransactions(b) }

// BenchmarkTransactionsRAM is the same workload with every data replica
// attached as ConfigZeus{RAM_only: true}: no YogaDB store, so nothing is written
// before an acknowledgment. This is the configuration to compare with the
// memory-only rates in the published ZeusDB evaluation.
//
//	go test -run '^$' -bench '^BenchmarkTransactions(RAM)?$' -benchtime=3s -count=3
func BenchmarkTransactionsRAM(b *testing.B) {
	useRAMOnly(b)
	benchmarkTransactions(b)
}

func benchmarkTransactions(b *testing.B) {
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
		name := fmt.Sprintf("member-%d", i)
		peer, stop := startMemberWithConfig(b, memberCfg, name, 150*time.Millisecond)
		b.Cleanup(stop)
		peers[i] = peer
	}
	for _, peer := range peers {
		waitRoster(b, peer, replicas)
	}
	addr := peers[0].member.TubeClient().GetMyPeerDetail().URL
	for _, tc := range []struct {
		name, kind    string
		clients, keys int
	}{
		{"Get", "get", 1, 1},
		{"Put", "put", 1, 1},
		{"Put8Clients", "put", 8, 1},
		{"PutTwoKeys", "put", 1, 2},
	} {
		b.Run(tc.name, func(b *testing.B) {
			clients := make([]*dbclient.Client, tc.clients)
			requests := make([]dbclient.Request, tc.clients)
			payloads := make([][]byte, tc.clients)
			for i := range clients {
				client, err := dbclient.Dial(b.Context(), cfg.RpcCfg, dbclient.Zeus, addr)
				if err != nil {
					b.Fatal(err)
				}
				b.Cleanup(client.Close)
				clients[i] = client
				payloads[i] = make([]byte, 64)
				seed := dbclient.Request{}
				for j := range tc.keys {
					key := fmt.Sprintf("%s-%d-%d", tc.name, i, j)
					op := dbclient.Op{Kind: "put", Key: key, Value: &dbclient.Record{Val: payloads[i], Vtyp: 7}}
					seed.Ops = append(seed.Ops, op)
					if tc.kind == "get" {
						op = dbclient.Op{Kind: "get", Key: key}
					}
					requests[i].Ops = append(requests[i].Ops, op)
				}
				if reply, err := client.Execute(b.Context(), seed); err != nil || !reply.Applied {
					b.Fatalf("seed client %d: applied=%t err=%v", i, reply.Applied, err)
				}
			}

			b.ReportAllocs()
			// Synchronous store transactions at the owner (replica 0) and at a
			// follower, to show what a commit costs on this disk.
			storeCost := func() (syncs [2]int, spent [2]time.Duration) {
				for i := range syncs {
					p := peers[i]
					_ = p.onLoop(b.Context(), func() {
						if p.disk != nil {
							syncs[i], spent[i] = p.disk.syncs, p.disk.syncTime
						}
					})
				}
				return
			}
			syncsBefore, spentBefore := storeCost()
			b.ResetTimer()
			var workers sync.WaitGroup
			for i, client := range clients {
				workers.Go(func() {
					var previous uint64
					for n := i; n < b.N; n += tc.clients {
						if tc.kind == "put" {
							binary.LittleEndian.PutUint64(payloads[i], previous+1)
						}
						reply, err := client.Execute(b.Context(), requests[i])
						if err != nil || !reply.Applied {
							b.Errorf("client %d: applied=%t err=%v", i, reply.Applied, err)
							return
						}
						for _, row := range reply.Values {
							v := row.Record
							if v == nil || len(v.Val) != 64 || v.Vtyp != 7 || binary.LittleEndian.Uint64(v.Val) != previous {
								b.Errorf("client %d: expected previous value %d, got %+v", i, previous, v)
								return
							}
						}
						if tc.kind == "put" {
							previous++
						}
					}
				})
			}
			workers.Wait()
			b.StopTimer()
			if !b.Failed() {
				b.ReportMetric(float64(b.N)/b.Elapsed().Seconds(), "txn/s")
				syncsAfter, spentAfter := storeCost()
				if owner := syncsAfter[0] - syncsBefore[0]; owner > 0 {
					b.ReportMetric(float64(owner)/float64(b.N), "owner-syncs/txn")
					b.ReportMetric(float64(syncsAfter[1]-syncsBefore[1])/float64(b.N), "follower-syncs/txn")
					b.ReportMetric(float64((spentAfter[0]-spentBefore[0]).Microseconds())/float64(owner)/1000, "ms/owner-sync")
				}
			}
		})
	}
}
