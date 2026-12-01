//go:build !synctest

package zeusdb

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

// Pre-copy over real TCP connections, real directories and real time: a
// node copies the founder's megabyte while it is outside the roster and the
// founder takes transactions, and then joins. The simulated-network tests
// cover the protocol; this one covers the sockets, and it is where the time
// the giver's database is closed for a snapshot is a real time. It waits out
// real leases, so it is skipped with -short.
func TestPrecopyOverTCP(t *testing.T) {
	if testing.Short() {
		t.Skip("waits out real membership leases")
	}
	base := t.TempDir()
	t.Setenv("ZDB_PAXOS_DATA_DIR", base)
	t.Setenv("RPC25519_SERVER_DATA_DIR", base)
	t.Setenv("XDG_CONFIG_HOME", base)
	t.Setenv("ZEUSDB_DATA_DIR", "")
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
	tx := func(s *Service, program Transaction) Result {
		t.Helper()
		res, err := s.Transact(t.Context(), program)
		if err != nil {
			t.Fatal(err)
		}
		return res
	}

	a, stopA := startMemberWithConfig(t, config(0), "member-0", 150*time.Millisecond)
	t.Cleanup(stopA)
	waitRoster(t, a, 1)
	const records, size = 10, 100 << 10
	for i := range records {
		tx(a, Transaction{txPut(fmt.Sprintf("key-%02d", i), strings.Repeat("v", size))})
	}
	var before tube.RMVersionTuple
	_ = a.onLoop(t.Context(), func() { before = a.m.roster.View })

	// The node that will be member-1 pre-copies, under the configuration
	// its member will start with.
	c := config(1)
	c.MyName = "member-1"
	c.PeerServiceName = tube.TUBE_CLIENT
	c.ClockDriftBound = 500 * time.Millisecond
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()

	// First against a founder that allows its database to be closed for no
	// time at all. Where the filesystem clones, a snapshot takes none and is
	// given. Where the files have to be copied, the founder says so without
	// closing anything, and the node has no pre-copy: it would join as any
	// new member does.
	var path string
	var limit time.Duration
	_ = a.onLoop(t.Context(), func() { path, limit = a.disk.path, a.snapshotLimit })
	if limit != storesync.DefaultSnapshotLimit {
		t.Fatalf("a member's snapshot limit is %v by default; want %v", limit, storesync.DefaultSnapshotLimit)
	}
	_, pre, err := storesync.EstimateSnapshot(path)
	if err != nil {
		t.Fatal(err)
	}
	if pre.Cloned < pre.Files {
		_ = a.onLoop(t.Context(), func() { a.snapshotLimit = time.Nanosecond })
		stats, err := Precopy(ctx, t.Name(), &c, storesync.PrecopyConfig{})
		if err == nil || !strings.Contains(err.Error(), storesync.ErrSnapshotSlow.Error()) || len(stats.Rounds) != 0 {
			t.Fatalf("pre-copy from a member that may not close its database long enough to copy its store: %+v, %v", stats, err)
		}
		t.Logf("refused: %v", err)
		var gave int
		var serving bool
		var failed error
		_ = a.onLoop(t.Context(), func() {
			gave, serving, failed = a.lastSnapshot.Files, a.leased(), a.fatal()
			a.snapshotLimit = limit
		})
		if gave != 0 || !serving || failed != nil {
			t.Fatalf("a member that refused a pre-copy: made a snapshot of %d files, serving %t, error %v", gave, serving, failed)
		}
		if left, _ := filepath.Glob(path + ".*"); len(left) != 0 {
			t.Fatalf("a refused pre-copy left %v beside the member's store", left)
		}
		if storesync.PrecopyGiver(filepath.Join(c.DataDir, filepath.Base(path))) != "" {
			t.Fatal("a refused pre-copy left the node a pre-copy")
		}
	}

	stats, err := Precopy(ctx, t.Name(), &c, storesync.PrecopyConfig{Rounds: 2, Settle: 64 << 10})
	if err != nil || stats.Skipped != "" || len(stats.Rounds) == 0 {
		t.Fatalf("pre-copy: %+v, %v", stats, err)
	}
	for i, r := range stats.Rounds {
		t.Logf("round %d: %d bytes sent in %v; the giver's database was closed for %v to snapshot %d files, %d bytes (%d cloned)",
			i+1, r.Sent, r.Took, r.Snapshot.Paused, r.Snapshot.Files, r.Snapshot.Bytes, r.Snapshot.Cloned)
	}
	whole := stats.Rounds[0].Sent
	if whole < records*size || stats.Rounds[0].Snapshot.Paused <= 0 {
		t.Fatalf("first round %+v; want the %d-byte store, from a snapshot that took time", stats.Rounds[0], records*size)
	}
	var after tube.RMVersionTuple
	var members int
	_ = a.onLoop(t.Context(), func() { after, members = a.m.roster.View, len(a.m.ids) })
	if !after.VersionEqual(&before) || members != 1 {
		t.Fatal("the roster changed while a node pre-copied")
	}
	// The founder serves, and takes one more record before the node joins.
	tx(a, Transaction{txPut("key-03", strings.Repeat("w", size))})

	b, stopB := startMemberWithConfig(t, c, "member-1", 150*time.Millisecond)
	t.Cleanup(stopB)
	waitRoster(t, a, 2)
	waitRoster(t, b, 2)
	var taken syncStats
	if err := b.onLoop(t.Context(), func() { taken = b.lastSync }); err != nil {
		t.Fatal(err)
	}
	if taken.from != a.id || !taken.precopied {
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
		got := tx(b, Transaction{txGet(fmt.Sprintf("key-%02d", i))})
		if got.Before[0] == nil || string(got.Before[0].Val) != strings.Repeat(want, size) {
			t.Fatalf("the joining member holds the wrong key-%02d", i)
		}
	}
	tx(b, Transaction{txPut("after", "join")})
	if got := tx(a, Transaction{txGet("after")}); got.Before[0] == nil || string(got.Before[0].Val) != "join" {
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
