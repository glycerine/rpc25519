package hermes

import (
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"github.com/glycerine/rpc25519/tube"
	"github.com/glycerine/rpc25519/tube/storesync"
)

// BenchmarkSnapshotMode measures what a pre-copy costs the member that
// gives it, by the size of its store. Its database is never closed for one.
//
// begin-ms is how long entering snapshot mode takes. The member's writers
// wait for that long: YogaDB writes out what the database still has in
// memory. end-ms is how long leaving it takes, after one megabyte has been
// written in the mode. The member serves throughout that; YogaDB writes the
// database's files a second time, with what it logged folded in, so the time
// grows with the store. end-idle-ms is the same when nothing was written in
// the mode, and nothing has to be folded in. A push lies between entering
// and leaving, for as long as it takes, and costs the member the reading of
// its files.
//
//	go test -run '^$' -bench SnapshotMode -benchtime 3x .
//
// It measures the volume that holds TMPDIR. HERMES_BENCH_STORE_MIB adds a
// store size.
func BenchmarkSnapshotMode(b *testing.B) {
	sizes := []int{16, 128, 512}
	if raw := os.Getenv("HERMES_BENCH_STORE_MIB"); raw != "" {
		n, err := strconv.Atoi(raw)
		if err != nil || n <= 0 {
			b.Fatalf("HERMES_BENCH_STORE_MIB=%q is not a size in MiB", raw)
		}
		sizes = append(sizes, n)
	}
	for _, mib := range sizes {
		b.Run(fmt.Sprintf("store=%dMiB", mib), func(b *testing.B) {
			now := time.Unix(100, 0)
			dir := filepath.Join(b.TempDir(), "db")
			r, err := NewReplica("giver", 0, func() time.Time { return now })
			if err == nil {
				err = r.openStore(dir, "cluster", "table", false)
			}
			if err != nil {
				b.Fatal(err)
			}
			defer r.stop()
			v := Roster{View: tube.RMVersionTuple{CzarLeaseEpoch: 1, WithinCzarVersion: 1, CzarLeaseUntilTm: now.Add(time.Hour)},
				Members: map[string]string{"giver": "giver"}, Routes: map[string]string{}, Tenure: map[string]Tenure{"giver": {Epoch: 1, Founder: true}}}
			r.Observe(v)
			if err := r.install(Checkpoint{Roster: v}); err != nil {
				b.Fatal(err)
			}
			r.Renew(tube.OperatingLeaseRenewal{Vers: v.View, Until: v.View.CzarLeaseUntilTm})
			const record = 256 << 10
			rng := rand.New(rand.NewPCG(1, uint64(mib)))
			value := make([]byte, record)
			id := uint64(0)
			put := func(key string) {
				for j := range value {
					value[j] = byte(rng.Uint32())
				}
				id++
				q := Request{Key: key, ID: id, Kind: Put, Write: &Value{Value: value}}
				_, done, err := r.Try(q)
				if !done && err == nil {
					r.admit(q.Key)
					_, done, err = r.Try(q)
				}
				if !done || err != nil {
					b.Fatalf("put %s: done=%t err=%v", key, done, err)
				}
			}
			for i := range mib << 20 / record {
				put(fmt.Sprintf("key-%06d", i))
			}

			var beginning, ending, idle time.Duration
			var size int64
			rounds := 0
			b.ResetTimer()
			for b.Loop() {
				// Once with nothing written in the mode.
				if _, _, err := r.beginSnapshot(); err != nil {
					b.Fatal(err)
				}
				t := time.Now()
				if err := r.endSnapshot(storesync.RemoveLog); err != nil {
					b.Fatal(err)
				}
				idle += time.Since(t)
				t0 := time.Now()
				_, files, err := r.beginSnapshot()
				t1 := time.Now()
				if err != nil {
					b.Fatal(err)
				}
				b.StopTimer()
				size = 0
				for _, f := range files {
					if info, err := os.Stat(f); err == nil {
						size += info.Size()
					}
				}
				for i := range 4 {
					put(fmt.Sprintf("key-%06d", i)) // a megabyte, written in the mode
				}
				b.StartTimer()
				t2 := time.Now()
				err = r.endSnapshot(storesync.RemoveLog)
				t3 := time.Now()
				if err != nil {
					b.Fatal(err)
				}
				beginning, ending = beginning+t1.Sub(t0), ending+t3.Sub(t2)
				rounds++
			}
			ms := func(d time.Duration) float64 { return float64(d.Microseconds()) / 1000 / float64(rounds) }
			b.ReportMetric(ms(beginning), "begin-ms")
			b.ReportMetric(ms(ending), "end-ms")
			b.ReportMetric(ms(idle), "end-idle-ms")
			b.ReportMetric(float64(size)/(1<<20), "store-MiB")
		})
	}
}
