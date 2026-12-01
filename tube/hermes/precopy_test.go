package hermes

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/glycerine/rpc25519/tube"
	"github.com/glycerine/rpc25519/tube/storesync"
)

// Pre-copy, the giver's side: Replica.snapshot. These tests need no network.
// The protocol between two nodes is tested in ../storesync, and a node that
// pre-copies and then joins a running tablespace in precopy_synctest_test.go
// and precopy_tcp_test.go.

// servingAlone is a replica on a store at dir that has installed a view of
// itself and holds a grant for it: a member that serves.
func servingAlone(t *testing.T, dir, id string, now *time.Time) *Replica {
	t.Helper()
	r := diskReplica(t, dir, id, now)
	v := Roster{View: tube.RMVersionTuple{CzarLeaseEpoch: 1, WithinCzarVersion: 1, CzarLeaseUntilTm: now.Add(time.Hour)},
		Members: map[string]string{id: id}, Routes: map[string]string{}, Tenure: map[string]Tenure{id: {Epoch: 1, Founder: true}}}
	r.Observe(v)
	if err := r.install(Checkpoint{Roster: v}); err != nil {
		t.Fatal(err)
	}
	r.Renew(tube.OperatingLeaseRenewal{Vers: v.View, Until: v.View.CzarLeaseUntilTm})
	return r
}

// readSnapshot opens a snapshot directory as the Hermes store it is, under
// another incarnation, checks YogaDB's own invariants on it, and returns the
// states it holds. Opening reads every key's two rows and fails if they
// disagree, which is what half of an update would look like.
func readSnapshot(t *testing.T, snap string) map[string]*KeyState {
	t.Helper()
	now := time.Unix(100, 0)
	reader, err := NewReplica("reader-"+filepath.Base(snap), 0, func() time.Time { return now })
	if err == nil {
		err = reader.openStore(snap, "cluster", "table", false)
	}
	if err != nil {
		t.Fatalf("the snapshot does not open as a Hermes store: %v", err)
	}
	defer reader.stop()
	if bad := reader.disk.db.CheckIntegrity(); len(bad) != 0 {
		t.Fatalf("the snapshot fails YogaDB's integrity check: %v", bad)
	}
	return accepted(reader)
}

func sameStates(got, want map[string]*KeyState) error {
	for key, w := range want {
		g, ok := got[key]
		if !ok {
			return fmt.Errorf("key %q is missing", key)
		}
		if !sameState(g, w) {
			return fmt.Errorf("key %q is at revision %d, want revision %d", key, g.Revision, w.Revision)
		}
	}
	for key := range got {
		if _, ok := want[key]; !ok {
			return fmt.Errorf("key %q is extra", key)
		}
	}
	return nil
}

// A snapshot of a serving member's store is a complete database of one
// moment. The member closes its database for it and opens it again: what it
// had accepted is all in the snapshot, nothing it accepts afterwards is, and
// it serves on as if nothing had happened.
func TestSnapshotIsACompleteDatabaseOfOneMoment(t *testing.T) {
	now := time.Unix(100, 0)
	dir := filepath.Join(t.TempDir(), "db")
	r := servingAlone(t, dir, "giver", &now)
	id := uint64(0)
	put := func(key, value string) {
		id++
		diskOp(t, r, Request{Key: key, ID: id, Kind: Put, Write: Bytes(value)})
	}
	for i := range 40 {
		put(fmt.Sprintf("small-%02d", i), fmt.Sprintf("value %d", i))
	}
	for i := range 8 {
		put(fmt.Sprintf("large-%d", i), strings.Repeat(strconv.Itoa(i), 64<<10))
	}
	id++
	diskOp(t, r, Request{Key: "small-07", ID: id, Kind: Put}) // deleted
	id++
	diskOp(t, r, Request{Key: "counter", ID: id, Kind: FetchAdd, Write: &Value{Value: []byte{9}}})
	at := accepted(r)

	snap, stats, err := r.snapshot(0)
	if err != nil {
		t.Fatal(err)
	}
	defer storesync.Discard(snap)
	if stats.Files == 0 || stats.Bytes < 8*64<<10 || stats.Paused <= 0 {
		t.Fatalf("snapshot stats %+v for a store of more than half a megabyte", stats)
	}
	r.mu.Lock()
	recorded, open, failed := r.lastSnapshot, r.disk.db != nil, r.storeErr
	r.mu.Unlock()
	if recorded != stats || !open || failed != nil {
		t.Fatalf("after a snapshot: recorded %+v, database open %t, store error %v", recorded, open, failed)
	}
	t.Logf("snapshot of %d files, %d bytes (%d cloned): the database was closed for %v", stats.Files, stats.Bytes, stats.Cloned, stats.Paused)

	// The member serves on, on a database it has opened again.
	put("small-00", "rewritten after the snapshot")
	put("large-3", strings.Repeat("z", 64<<10))
	put("after", "the snapshot")
	id++
	diskOp(t, r, Request{Key: "small-11", ID: id, Kind: Put}) // deleted after
	id++
	if got := diskOp(t, r, Request{Key: "large-5", ID: id}); got.Before == nil || len(got.Before.Value) != 64<<10 {
		t.Fatal("a value written before the snapshot cannot be read after it")
	}
	id++
	if got := diskOp(t, r, Request{Key: "after", ID: id}); got.Before == nil || string(got.Before.Value) != "the snapshot" {
		t.Fatal("a value written after the snapshot cannot be read")
	}

	// The snapshot is the store as it was, whatever the member did since.
	if err := sameStates(readSnapshot(t, snap), at); err != nil {
		t.Fatalf("the snapshot is not the store at the moment it was made: %v", err)
	}
	// And the store is what the member has accepted: a restart finds it.
	want := accepted(r)
	r.stop()
	if err := sameStates(readSnapshot(t, dir), want); err != nil {
		t.Fatalf("the store after a snapshot: %v", err)
	}
}

// Snapshots are taken while the member takes writes. Each must be a
// database that opens, in which every key holds a value its writer wrote,
// none older than what had been acknowledged when the snapshot began. And no
// write may find the database closed: that would stop the member for good.
func TestSnapshotsWhileTheMemberTakesWrites(t *testing.T) {
	now := time.Unix(100, 0)
	dir := filepath.Join(t.TempDir(), "db")
	r := servingAlone(t, dir, "giver", &now)
	const writers = 4
	var acked [writers]atomic.Int64
	var ids atomic.Uint64
	stop := make(chan struct{})
	var wg sync.WaitGroup
	fail := make(chan error, writers)
	for w := range writers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			key := fmt.Sprintf("writer-%d", w)
			pad := strings.Repeat("p", 2<<10)
			for n := int64(1); ; n++ {
				select {
				case <-stop:
					return
				default:
				}
				q := Request{Key: key, ID: ids.Add(1), Kind: Put, Write: Bytes(strconv.FormatInt(n, 10) + ":" + pad)}
				for {
					_, done, err := r.Try(q)
					if err != nil {
						fail <- fmt.Errorf("%s write %d: %w", key, n, err)
						return
					}
					if done {
						break
					}
					r.admit(key)
				}
				acked[w].Store(n)
			}
		}()
	}
	counter := func(states map[string]*KeyState, w int) int64 {
		s := states[fmt.Sprintf("writer-%d", w)]
		if s == nil || s.Value == nil {
			return 0
		}
		head, _, _ := strings.Cut(string(s.Value.Value), ":")
		n, err := strconv.ParseInt(head, 10, 64)
		if err != nil {
			t.Fatalf("writer %d's key holds bytes it never wrote: %q", w, head)
		}
		return n
	}
	var last [writers]int64
	var pauses []time.Duration
	for round := range 6 {
		var before [writers]int64
		for w := range writers {
			before[w] = acked[w].Load()
		}
		snap, stats, err := r.snapshot(0)
		if err != nil {
			t.Fatalf("snapshot %d: %v", round, err)
		}
		pauses = append(pauses, stats.Paused)
		var after [writers]int64
		for w := range writers {
			after[w] = acked[w].Load()
		}
		states := readSnapshot(t, snap)
		storesync.Discard(snap)
		for w := range writers {
			n := counter(states, w)
			// One write may be accepted and not yet acknowledged.
			if n < before[w] || n > after[w]+1 || n < last[w] {
				t.Fatalf("snapshot %d holds write %d of writer %d; %d were acknowledged before it began, %d after it returned, and the snapshot before held %d",
					round, n, w, before[w], after[w], last[w])
			}
			last[w] = n
		}
		time.Sleep(5 * time.Millisecond)
	}
	close(stop)
	wg.Wait()
	select {
	case err := <-fail:
		t.Fatalf("a write failed while snapshots were taken: %v", err)
	default:
	}
	r.mu.Lock()
	failed := r.storeErr
	r.mu.Unlock()
	if failed != nil {
		t.Fatalf("the store failed: %v", failed)
	}
	if left, _ := filepath.Glob(dir + ".*"); len(left) != 0 {
		t.Fatalf("left beside the store: %v", left)
	}
	total := int64(0)
	for w := range writers {
		total += acked[w].Load()
	}
	if total < writers {
		t.Fatalf("only %d writes were acknowledged while six snapshots were taken", total)
	}
	t.Logf("%d writes acknowledged across six snapshots; the database was closed for %v", total, pauses)
}

// A replica gives a snapshot only if it has a store directory, has installed
// a view, and is not in the middle of giving or taking a directory for a
// view change. A refusal leaves the store open and nothing beside it.
func TestSnapshotRefused(t *testing.T) {
	now := time.Unix(100, 0)
	refused := func(t *testing.T, r *Replica, dir string) {
		t.Helper()
		snap, _, err := r.snapshot(0)
		if !errors.Is(err, ErrUnavailable) || snap != "" {
			t.Fatalf("snapshot gave %q, %v; want a refusal", snap, err)
		}
		if dir != "" {
			if left, _ := filepath.Glob(dir + ".*"); len(left) != 0 {
				t.Fatalf("a refused snapshot left %v", left)
			}
		}
	}
	t.Run("no view installed", func(t *testing.T) {
		dir := filepath.Join(t.TempDir(), "db")
		refused(t, diskReplica(t, dir, "fresh", &now), dir)
	})
	t.Run("RAM only", func(t *testing.T) {
		f := newFixture(t, "ram")
		refused(t, f.nodes["ram"], "")
	})
	t.Run("store in memory", func(t *testing.T) {
		f := storedFixture(t, "nodisk")
		refused(t, f.nodes["nodisk"], "")
	})
	for name, set := range map[string]func(r *Replica){
		"giving its directory to a member": func(r *Replica) { r.giving = true },
		"taking a member's directory":      func(r *Replica) { r.taking = &Report{} },
		"store failed":                     func(r *Replica) { r.failStore(errors.New("disk")) },
	} {
		t.Run(name, func(t *testing.T) {
			dir := filepath.Join(t.TempDir(), "db")
			r := servingAlone(t, dir, "member", &now)
			r.mu.Lock()
			set(r)
			r.mu.Unlock()
			refused(t, r, dir)
			r.mu.Lock()
			open := r.disk.db != nil
			r.giving, r.taking = false, nil
			r.mu.Unlock()
			if !open {
				t.Fatal("a refused snapshot closed the database")
			}
		})
	}
	t.Run("stopped", func(t *testing.T) {
		dir := filepath.Join(t.TempDir(), "db")
		r := servingAlone(t, dir, "member", &now)
		r.stop()
		refused(t, r, dir)
	})
}

// The member whose directory was pre-copied is asked first for the store:
// the pre-copy differs least from its files.
func TestPrecopyGiverIsAskedFirst(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "db")
	ids := []string{"a", "b", "c", "d"}
	if got := precopiedFirst(dir, ids); !slices.Equal(got, ids) {
		t.Fatalf("without a pre-copy the order changed: %v", got)
	}
	// Make a pre-copy the way a round leaves one.
	now := time.Unix(100, 0)
	r := servingAlone(t, dir, "c", &now)
	snap, _, err := r.snapshot(0)
	if err != nil {
		t.Fatal(err)
	}
	defer storesync.Discard(snap)
	for giver, want := range map[string][]string{
		"c":    {"c", "a", "b", "d"},
		"a":    {"a", "b", "c", "d"},
		"d":    {"d", "a", "b", "c"},
		"gone": {"a", "b", "c", "d"},
	} {
		joiner := filepath.Join(t.TempDir(), "joiner")
		plantPrecopy(t, joiner, snap, giver)
		if got := precopiedFirst(joiner, slices.Clone(ids)); !slices.Equal(got, want) {
			t.Fatalf("pre-copy from %s: order %v, want %v", giver, got, want)
		}
		if !slices.Equal(ids, []string{"a", "b", "c", "d"}) {
			t.Fatal("the caller's list was changed")
		}
	}
}

// plantPrecopy makes a copy of the directory from the pre-copy beside the
// store at dir, as given by giver.
func plantPrecopy(t *testing.T, dir, from, giver string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(dir), 0700); err != nil {
		t.Fatal(err)
	}
	copied := dir + ".copy"
	if err := os.CopyFS(copied, os.DirFS(from)); err != nil {
		t.Fatal(err)
	}
	if err := storesync.SetPrecopy(dir, copied, giver); err != nil {
		t.Fatal(err)
	}
}

// A replica does not close its database for a snapshot that it would have
// to give up: where the files have to be copied and that would take longer
// than it allows, it refuses with its database open. Where the filesystem
// clones, the limit does not come into it.
func TestSnapshotRefusedWhereItWouldTakeTooLong(t *testing.T) {
	now := time.Unix(100, 0)
	dir := filepath.Join(t.TempDir(), "db")
	r := servingAlone(t, dir, "giver", &now)
	for i := range 8 {
		diskOp(t, r, Request{Key: fmt.Sprintf("large-%d", i), ID: uint64(i + 1), Kind: Put, Write: Bytes(strings.Repeat("v", 64<<10))})
	}
	_, pre, err := storesync.EstimateSnapshot(dir)
	if err != nil {
		t.Fatal(err)
	}
	closedAt := 0
	r.mu.Lock()
	r.whileClosed = func() { closedAt++ }
	r.mu.Unlock()
	snap, _, err := r.snapshot(time.Nanosecond)
	if pre.Cloned == pre.Files {
		if err != nil {
			t.Fatalf("this filesystem clones, and a snapshot under a limit failed: %v", err)
		}
		storesync.Discard(snap)
		return
	}
	if !errors.Is(err, storesync.ErrSnapshotSlow) || snap != "" {
		t.Fatalf("a snapshot that must copy %d bytes within a nanosecond gave %q, %v", pre.Bytes, snap, err)
	}
	if closedAt != 0 {
		t.Fatal("the database was closed for a snapshot that was refused")
	}
	r.mu.Lock()
	open, failed, recorded := r.disk.db != nil, r.storeErr, r.lastSnapshot.Files
	r.mu.Unlock()
	if !open || failed != nil || recorded != 0 {
		t.Fatalf("after a refusal: database open %t, store error %v, %d files recorded as given", open, failed, recorded)
	}
	if left, _ := filepath.Glob(dir + ".*"); len(left) != 0 {
		t.Fatalf("a refused snapshot left %v", left)
	}
	// With time enough, the same replica gives it.
	snap, stats, err := r.snapshot(time.Minute)
	if err != nil || closedAt != 1 || stats.Files == 0 {
		t.Fatalf("a snapshot with a minute to finish: %+v, %v", stats, err)
	}
	storesync.Discard(snap)
}
