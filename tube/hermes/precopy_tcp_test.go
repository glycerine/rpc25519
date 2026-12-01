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

// Pre-copy over real TCP connections, real directories and real time: a
// node copies the founder's megabyte while it is outside the roster and the
// founder takes writes, and then joins. The simulated-network tests cover
// the protocol; this one covers the sockets, and it is where the time the
// giver's database is closed for a snapshot is a real time. It waits out
// real leases, so it is skipped with -short.
func TestPrecopyOverTCP(t *testing.T) {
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

	// First against a founder that allows its database to be closed for no
	// time at all. Where the filesystem clones, a snapshot takes none and is
	// given. Where the files have to be copied, the founder says so without
	// closing anything, and the node has no pre-copy: it would join as any
	// new member does.
	_, pre, err := storesync.EstimateSnapshot(a.replica.disk.path)
	if err != nil {
		t.Fatal(err)
	}
	limit := a.snapshotLimit
	if limit != storesync.DefaultSnapshotLimit {
		t.Fatalf("a member's snapshot limit is %v by default; want %v", limit, storesync.DefaultSnapshotLimit)
	}
	if pre.Cloned < pre.Files {
		a.snapshotLimit = time.Nanosecond
		stats, err := Precopy(ctx, t.Name(), &c, storesync.PrecopyConfig{})
		if err == nil || !strings.Contains(err.Error(), storesync.ErrSnapshotSlow.Error()) || len(stats.Rounds) != 0 {
			t.Fatalf("pre-copy from a member that may not close its database long enough to copy its store: %+v, %v", stats, err)
		}
		t.Logf("refused: %v", err)
		a.replica.mu.Lock()
		gave, open, failed := a.replica.lastSnapshot.Files, a.replica.open(), a.replica.storeErr
		a.replica.mu.Unlock()
		if gave != 0 || !open || failed != nil {
			t.Fatalf("a member that refused a pre-copy: made a snapshot of %d files, serving %t, store error %v", gave, open, failed)
		}
		if left, _ := filepath.Glob(a.replica.disk.path + ".*"); len(left) != 0 {
			t.Fatalf("a refused pre-copy left %v beside the member's store", left)
		}
		if storesync.PrecopyGiver(filepath.Join(c.DataDir, filepath.Base(a.replica.disk.path))) != "" {
			t.Fatal("a refused pre-copy left the node a pre-copy")
		}
		a.snapshotLimit = limit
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

// A snapshot can keep the giver's database closed for a long time: where the
// filesystem cannot clone, for as long as it takes to copy the store. The
// giver answers nothing meanwhile, but it must keep its seat. An RMember
// stops its heartbeats once ten of its grants have not been taken, which is
// about ten seconds; the czar then drops the member, or, if the member is the
// czar, its lease runs out. Here the database is closed for 25 seconds, in
// real time. Without storesync.HoldUpcalls the roster changes under the
// giver; with it, nothing but the wait is seen.
func TestLongSnapshotKeepsTheGiverInTheRoster(t *testing.T) {
	if testing.Short() {
		t.Skip("keeps a database closed for 25 seconds of real time")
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
		ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
		defer cancel()
		got, err := s.Do(ctx, q)
		if err != nil {
			t.Fatal(err)
		}
		return got
	}
	a := start(0)
	waitInstalled(t, a, 1)
	do(a, Request{Key: "k", Kind: Put, Write: Bytes(strings.Repeat("v", 64<<10))})
	b := start(1)
	waitInstalled(t, a, 2)
	waitInstalled(t, b, 2)
	before := a.replica.target()

	const closed = 25 * time.Second
	for _, s := range []*Service{a, b} {
		s.replica.mu.Lock()
		s.replica.whileClosed = func() { time.Sleep(closed) }
		s.replica.mu.Unlock()
	}
	c := config(2)
	c.MyName = "member-2"
	c.PeerServiceName = tube.TUBE_CLIENT
	c.ClockDriftBound = 500 * time.Millisecond
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Minute)
	stats, err := Precopy(ctx, t.Name(), &c, storesync.PrecopyConfig{Rounds: 1})
	cancel()
	if err != nil || len(stats.Rounds) != 1 {
		t.Fatalf("pre-copy from a member whose snapshot takes long: %+v, %v", stats, err)
	}
	if paused := stats.Rounds[0].Snapshot.Paused; paused < closed {
		t.Fatalf("the giver's database was closed for %v; the test meant %v", paused, closed)
	}
	// The roster is as it was, at both members, and stays so past the
	// leases that would have run out.
	time.Sleep(8 * time.Second)
	for _, s := range []*Service{a, b} {
		if after := s.replica.target(); !after.View.VersionEqual(&before.View) || len(after.Members) != 2 {
			t.Fatalf("the roster at %s changed while a member's database was closed for a snapshot: %v with %d members, was %v",
				s.replica.id, after.View.Short(), len(after.Members), before.View.Short())
		}
	}
	// And the pair serves.
	waitInstalled(t, a, 2)
	waitInstalled(t, b, 2)
	do(a, Request{Key: "after", Kind: Put, Write: Bytes("the long snapshot")})
	if got := do(b, Request{Key: "after"}); got.Before == nil || string(got.Before.Value) != "the long snapshot" {
		t.Fatal("the members do not serve after a long snapshot")
	}
}
