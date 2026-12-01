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

// BenchmarkSnapshotPause measures what a pre-copy costs the member that
// gives it: how long its database is closed for one snapshot, by the size of
// the store, and where that time goes. The data plane waits for that long.
//
// Where the filesystem can clone a file, the snapshot takes the same time
// whatever the size and the pause is the closing and the reopening of the
// database. Where it cannot, the files are copied and the pause grows with
// the store. The cloned metric says which this was: 1 if every file was
// cloned, 0 if every file was copied.
//
//	go test -run '^$' -bench SnapshotPause -benchtime 3x .
//
// It measures the volume that holds TMPDIR. HERMES_BENCH_STORE_MIB adds a
// store size.
func BenchmarkSnapshotPause(b *testing.B) {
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
			for i := range mib << 20 / record {
				for j := range value {
					value[j] = byte(rng.Uint32())
				}
				q := Request{Key: fmt.Sprintf("key-%06d", i), ID: uint64(i + 1), Kind: Put, Write: &Value{Value: value}}
				_, done, err := r.Try(q)
				if !done && err == nil {
					r.admit(q.Key)
					_, done, err = r.Try(q)
				}
				if !done || err != nil {
					b.Fatalf("put %d: done=%t err=%v", i, done, err)
				}
			}

			var closing, copying, opening time.Duration
			var stats storesync.SnapshotStats
			rounds := 0
			b.ResetTimer()
			for b.Loop() {
				// What Replica.snapshot does, with a clock between the steps.
				r.mu.Lock()
				t0 := time.Now()
				r.disk.suspend()
				t1 := time.Now()
				snap, got, err := storesync.Snapshot(r.disk.path, 0)
				t2 := time.Now()
				rerr := r.disk.resume()
				t3 := time.Now()
				r.mu.Unlock()
				if err != nil || rerr != nil {
					b.Fatalf("snapshot: %v; reopening: %v", err, rerr)
				}
				closing, copying, opening = closing+t1.Sub(t0), copying+t2.Sub(t1), opening+t3.Sub(t2)
				stats = got
				rounds++
				b.StopTimer()
				storesync.Discard(snap)
				b.StartTimer()
			}
			ms := func(d time.Duration) float64 { return float64(d.Microseconds()) / 1000 / float64(rounds) }
			b.ReportMetric(ms(closing), "close-ms")
			b.ReportMetric(ms(copying), "snapshot-ms")
			b.ReportMetric(ms(opening), "reopen-ms")
			b.ReportMetric(ms(closing+copying+opening), "paused-ms")
			b.ReportMetric(float64(stats.Bytes)/(1<<20), "store-MiB")
			b.ReportMetric(float64(stats.Cloned)/float64(max(stats.Files, 1)), "cloned")
		})
	}
}
