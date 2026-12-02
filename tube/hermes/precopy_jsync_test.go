//go:build !synctest

package hermes

import (
	"context"
	"fmt"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/glycerine/rpc25519/tube"
	"github.com/glycerine/rpc25519/tube/storesync"
)

// Pre-copy by jsync over real rpc25519 connections, real directories and
// real time: a node copies the founder's megabyte while it is outside the
// roster and the founder takes writes, and then joins. Everything travels
// through the jsync API, on whatever transport rpc25519 is configured for.
// The simulated-network tests cover the protocol; this one covers a real
// network, and it is where the time a write takes at a member that is giving
// a pre-copy is a real time. It waits out real leases, so it is skipped with
// -short.
func TestPrecopyByJsyncOverRealConnections(t *testing.T) {
	if testing.Short() {
		t.Skip("waits out real membership leases")
	}
	base := t.TempDir()
	t.Setenv("ZDB_PAXOS_DATA_DIR", base)
	t.Setenv("RPC25519_SERVER_DATA_DIR", base)
	t.Setenv("XDG_CONFIG_HOME", base)
	t.Setenv("HERMES_DATA_DIR", "")
	cfg := tube.NewTubeConfigTest(3, t.Name(), false)
	cluster, _, _, _ := tube.SetupTestClusterWithCustomConfig(cfg, t, 3, 0, 0)
	t.Cleanup(cluster.Close)
	config := func(i int) tube.TubeConfig {
		memberCfg := *cfg
		memberCfg.NoDisk = false
		memberCfg.DataDir = filepath.Join(base, fmt.Sprintf("data-%d", i))
		memberCfg.RpcCfg = cfg.RpcCfg.CloneForNewServer()
		return memberCfg
	}
	start := func(i int) *Service {
		s, stop := startMemberWithConfig(t, config(i), fmt.Sprintf("member-%d", i))
		t.Cleanup(stop)
		return s
	}
	id := uint64(0)
	do := func(s *Service, q Request) Result {
		t.Helper()
		id++
		q.ID = id
		ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
		defer cancel()
		got, err := s.Do(ctx, q)
		if err != nil {
			t.Fatal(err)
		}
		return got
	}

	a := start(0)
	waitInstalled(t, a, 1)
	const records, size = 10, 100 << 10
	for i := range records {
		do(a, Request{Key: fmt.Sprintf("key-%02d", i), Kind: Put, Write: Bytes(strings.Repeat("v", size))})
	}
	before := a.replica.target()

	// The node that will be member-1 pre-copies, under the configuration
	// its member will start with.
	c := config(1)
	c.MyName = "member-1"
	c.PeerServiceName = tube.TUBE_CLIENT
	c.ClockDriftBound = 500 * time.Millisecond
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()

	// The founder takes writes for as long as the node pre-copies. Its
	// database is not closed for any of it, so none of them waits for long.
	stopWrites, writes := make(chan struct{}), make(chan [2]time.Duration, 1)
	go func() {
		var n, slowest time.Duration
		for i := 0; ; i++ {
			select {
			case <-stopWrites:
				writes <- [2]time.Duration{n, slowest}
				return
			default:
			}
			began := time.Now()
			wctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
			_, err := a.Do(wctx, Request{Key: fmt.Sprintf("during-%04d", i), ID: uint64(1_000_000 + i), Kind: Put, Write: Bytes(fmt.Sprintf("written while the node pre-copied, %d", i))})
			cancel()
			if err != nil {
				t.Errorf("a write to the founder while it gave a pre-copy: %v", err)
				writes <- [2]time.Duration{n, slowest}
				return
			}
			n, slowest = n+1, max(slowest, time.Since(began))
		}
	}()
	stats, err := Precopy(ctx, t.Name(), &c, storesync.PrecopyConfig{Rounds: 2, Settle: 1})
	close(stopWrites)
	during := <-writes
	if err != nil || stats.Skipped != "" || len(stats.Rounds) != 2 {
		t.Fatalf("pre-copy: %+v, %v", stats, err)
	}
	for i, r := range stats.Rounds {
		t.Logf("round %d: %d bytes sent in %v; %d files of %d bytes, and a log of %d bytes in %d files",
			i+1, r.Sent, r.Took, r.Files, r.Bytes, r.Log, r.Segments)
	}
	t.Logf("%d writes were acknowledged while the founder gave the pre-copy; the slowest took %v", int64(during[0]), during[1])
	whole := stats.Rounds[0].Sent
	if whole < records*size || stats.Rounds[0].Log == 0 {
		t.Fatalf("first round %+v; want the %d-byte store, and a log of what was written meanwhile", stats.Rounds[0], records*size)
	}
	if during[0] == 0 || during[1] > 5*time.Second {
		t.Fatalf("%d writes were acknowledged while the founder gave the pre-copy, the slowest in %v", int64(during[0]), during[1])
	}
	a.replica.mu.Lock()
	frozen, open, failed := a.replica.disk.frozen, a.replica.open(), a.replica.storeErr
	a.replica.mu.Unlock()
	if frozen || !open || failed != nil {
		t.Fatalf("the founder after the pre-copy: in snapshot mode %t, serving %t, store error %v", frozen, open, failed)
	}
	if left := append(snapshotLeft(a.replica.disk.path), beside(a.replica.disk.path)...); len(left) != 0 {
		t.Fatalf("left in or beside the founder's store: %v", left)
	}
	if after := a.replica.target(); !after.View.VersionEqual(&before.View) || len(after.Members) != 1 {
		t.Fatal("the roster changed while a node pre-copied")
	}
	// The founder serves, and takes one more record before the node joins.
	do(a, Request{Key: "key-03", Kind: Put, Write: Bytes(strings.Repeat("w", size))})

	b, stop := startMemberWithConfig(t, c, "member-1")
	t.Cleanup(stop)
	waitInstalled(t, a, 2)
	waitInstalled(t, b, 2)
	b.replica.mu.Lock()
	taken := b.replica.lastSync
	b.replica.mu.Unlock()
	if taken.from != a.replica.id || !taken.precopied {
		t.Fatalf("the node was given its store by %q, from a pre-copy: %t", taken.from, taken.precopied)
	}
	t.Logf("the push that admitted the node sent %d bytes; the store was %d", taken.bytes, whole)
	if taken.bytes > whole/2 {
		t.Fatalf("the push that admitted the node sent %d bytes of a %d-byte store that it had pre-copied", taken.bytes, whole)
	}
	for i := range records {
		want := "v"
		if i == 3 {
			want = "w"
		}
		if got := do(b, Request{Key: fmt.Sprintf("key-%02d", i)}); got.Before == nil || string(got.Before.Value) != strings.Repeat(want, size) {
			t.Fatalf("the joining member holds the wrong key-%02d", i)
		}
	}
	for i := range int(during[0]) {
		want := fmt.Sprintf("written while the node pre-copied, %d", i)
		if got := do(b, Request{Key: fmt.Sprintf("during-%04d", i)}); got.Before == nil || string(got.Before.Value) != want {
			t.Fatalf("the joining member lacks during-%04d, acknowledged while it pre-copied", i)
		}
	}
	do(b, Request{Key: "after", Kind: Put, Write: Bytes("join")})
	if got := do(a, Request{Key: "after"}); got.Before == nil || string(got.Before.Value) != "join" {
		t.Fatal("a write through the new member did not reach the founder")
	}
}

// A node that keeps no store on disk has nothing to pre-copy into.
func TestPrecopyWithoutADisk(t *testing.T) {
	stats, err := Precopy(t.Context(), "table", &tube.TubeConfig{MyName: "node", NoDisk: true}, storesync.PrecopyConfig{})
	if err != nil || stats.Skipped != storesync.SkippedNoDisk {
		t.Fatalf("%+v, %v", stats, err)
	}
	if _, err := Precopy(t.Context(), "table", &tube.TubeConfig{}, storesync.PrecopyConfig{}); err == nil {
		t.Fatal("a pre-copy without a node name was accepted")
	}
}
