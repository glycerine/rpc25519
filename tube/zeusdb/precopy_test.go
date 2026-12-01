package zeusdb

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

	"github.com/glycerine/rpc25519/tube/storesync"
)

// Pre-copy, the giver's side: Service.snapshot. These tests need no network.
// The protocol between two nodes is tested in ../storesync, and a node that
// pre-copies and then joins a running tablespace in precopy_synctest_test.go
// and precopy_tcp_test.go.

// servingAlone is a member on a store at dir that runs a view of itself.
func servingAlone(t *testing.T, id, dir string) (*Service, *recoveryNet) {
	t.Helper()
	s := recoveryPeer(t, id, false, dir)
	n := connect(t, s)
	n.founded(id)
	return s, n
}

// readSnapshot opens a snapshot directory as the ZeusDB store it is, under
// another incarnation, checks YogaDB's own invariants on it, and returns
// what it holds.
func readSnapshot(t *testing.T, snap string) Snapshot {
	t.Helper()
	d, err := openStore("reader-"+filepath.Base(snap), snap, "cluster", "table", false)
	if err != nil {
		t.Fatalf("the snapshot does not open as a ZeusDB store: %v", err)
	}
	defer d.close()
	if bad := d.db.CheckIntegrity(); len(bad) != 0 {
		t.Fatalf("the snapshot fails YogaDB's integrity check: %v", bad)
	}
	full, err := d.snapshot(true)
	if err != nil {
		t.Fatalf("the snapshot cannot be read: %v", err)
	}
	return full
}

func sameRecords(got, want map[string]*Value) error {
	for key, w := range want {
		g := got[key]
		if g == nil {
			return fmt.Errorf("record %q is missing", key)
		}
		if string(g.Val) != string(w.Val) || g.Hlc != w.Hlc || g.Vtyp != w.Vtyp {
			return fmt.Errorf("record %q differs", key)
		}
	}
	for key := range got {
		if want[key] == nil {
			return fmt.Errorf("record %q is extra", key)
		}
	}
	return nil
}

// A snapshot of a serving member's store is a complete database of one
// moment. The member closes its database for it and opens it again: what it
// had published is all in the snapshot, nothing it publishes afterwards is,
// and it serves on as if nothing had happened.
func TestSnapshotIsACompleteDatabaseOfOneMoment(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "db")
	s, n := servingAlone(t, "giver", dir)
	put := func(key, value string) { n.run("giver", Transaction{txPut(key, value)}, "giver") }
	for i := range 40 {
		put(fmt.Sprintf("small-%02d", i), fmt.Sprintf("value %d", i))
	}
	for i := range 8 {
		put(fmt.Sprintf("large-%d", i), strings.Repeat(strconv.Itoa(i), 64<<10))
	}
	n.run("giver", Transaction{{Kind: Delete, Key: "small-07"}}, "giver")
	// One transaction over several records: all of it or none.
	n.run("giver", Transaction{txPut("pair-left", "1"), txPut("pair-right", "1")}, "giver")
	_, at := n.records("giver")

	snap, stats, err := s.snapshot(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer storesync.Discard(snap)
	if stats.Files == 0 || stats.Bytes < 8*64<<10 || stats.Paused <= 0 {
		t.Fatalf("snapshot stats %+v for a store of more than half a megabyte", stats)
	}
	var recorded storesync.SnapshotStats
	var open bool
	var failed error
	if err := s.onLoop(t.Context(), func() { recorded, open, failed = s.lastSnapshot, s.disk.db != nil, s.fatal() }); err != nil {
		t.Fatal(err)
	}
	if recorded != stats || !open || failed != nil {
		t.Fatalf("after a snapshot: recorded %+v, database open %t, error %v", recorded, open, failed)
	}
	t.Logf("snapshot of %d files, %d bytes (%d cloned): the database was closed for %v", stats.Files, stats.Bytes, stats.Cloned, stats.Paused)

	// The member serves on, on a database it has opened again.
	put("small-00", "rewritten after the snapshot")
	put("large-3", strings.Repeat("z", 64<<10))
	put("after", "the snapshot")
	n.run("giver", Transaction{{Kind: Delete, Key: "small-11"}}, "giver")
	n.run("giver", Transaction{txPut("pair-left", "2"), txPut("pair-right", "2")}, "giver")
	got := n.run("giver", Transaction{txGet("large-5"), txGet("after")}, "giver")
	if got.Before[0] == nil || len(got.Before[0].Val) != 64<<10 || got.Before[1] == nil || string(got.Before[1].Val) != "the snapshot" {
		t.Fatal("the member does not read what it wrote before and after the snapshot")
	}

	// The snapshot is the store as it was, whatever the member did since.
	held := readSnapshot(t, snap)
	if err := sameRecords(held.Keys, at); err != nil {
		t.Fatalf("the snapshot is not the store at the moment it was made: %v", err)
	}
	// And the store is what the member has published: a restart finds it.
	memory, stored := n.records("giver")
	if err := sameRecords(stored, memory); err != nil {
		t.Fatalf("the store after a snapshot is not what the member holds: %v", err)
	}
}

// Snapshots are taken while the member takes transactions. Each must be a
// database that opens, in which every writer's two records agree (they are
// written by one transaction), with nothing older than what had been
// answered when the snapshot began. And no transaction may find the database
// closed: that would stop the member for good.
func TestSnapshotsWhileTheMemberTakesTransactions(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "db")
	s, _ := servingAlone(t, "giver", dir)
	const writers = 4
	var acked [writers]atomic.Int64
	stop := make(chan struct{})
	fail := make(chan error, writers)
	var wg sync.WaitGroup
	submit := func(tx Transaction) error {
		program, keys, readOnly, err := tx.prepare()
		if err != nil {
			return err
		}
		c := &call{tx: program, keys: keys, readOnly: readOnly, result: make(chan callResult, 1)}
		if err := s.onLoop(t.Context(), func() {
			if !s.leased() {
				c.result <- callResult{err: ErrUnavailable}
				return
			}
			s.m.queue = append(s.m.queue, c)
			s.m.progress()
			if s.m.seen[s.id] > s.m.val[s.id] {
				s.m.progress() // as Run does for a view of one
			}
		}); err != nil {
			return err
		}
		select {
		case got := <-c.result:
			return got.err
		case <-time.After(30 * time.Second):
			return errors.New("no answer")
		}
	}
	for w := range writers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			left, right := fmt.Sprintf("writer-%d-left", w), fmt.Sprintf("writer-%d-right", w)
			pad := strings.Repeat("p", 2<<10)
			for n := int64(1); ; n++ {
				select {
				case <-stop:
					return
				default:
				}
				v := strconv.FormatInt(n, 10) + ":" + pad
				if err := submit(Transaction{txPut(left, v), txPut(right, v)}); err != nil {
					fail <- fmt.Errorf("writer %d transaction %d: %w", w, n, err)
					return
				}
				acked[w].Store(n)
			}
		}()
	}
	counter := func(keys map[string]*Value, w int) int64 {
		left, right := keys[fmt.Sprintf("writer-%d-left", w)], keys[fmt.Sprintf("writer-%d-right", w)]
		if left == nil && right == nil {
			return 0
		}
		if left == nil || right == nil || string(left.Val) != string(right.Val) {
			t.Fatalf("the snapshot holds half of a transaction of writer %d", w)
		}
		head, _, _ := strings.Cut(string(left.Val), ":")
		n, err := strconv.ParseInt(head, 10, 64)
		if err != nil {
			t.Fatalf("writer %d's record holds bytes it never wrote: %q", w, head)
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
		snap, stats, err := s.snapshot(t.Context())
		if err != nil {
			t.Fatalf("snapshot %d: %v", round, err)
		}
		pauses = append(pauses, stats.Paused)
		var after [writers]int64
		for w := range writers {
			after[w] = acked[w].Load()
		}
		held := readSnapshot(t, snap)
		storesync.Discard(snap)
		for w := range writers {
			n := counter(held.Keys, w)
			// One transaction may be installed and not yet answered.
			if n < before[w] || n > after[w]+1 || n < last[w] {
				t.Fatalf("snapshot %d holds transaction %d of writer %d; %d were answered before it began, %d after it returned, and the snapshot before held %d",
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
		t.Fatalf("a transaction failed while snapshots were taken: %v", err)
	default:
	}
	var failed error
	if err := s.onLoop(t.Context(), func() { failed = s.fatal() }); err != nil || failed != nil {
		t.Fatalf("the member failed: %v %v", err, failed)
	}
	if left, _ := filepath.Glob(dir + ".*"); len(left) != 0 {
		t.Fatalf("left beside the store: %v", left)
	}
	total := int64(0)
	for w := range writers {
		total += acked[w].Load()
	}
	if total < writers {
		t.Fatalf("only %d transactions were answered while six snapshots were taken", total)
	}
	t.Logf("%d transactions answered across six snapshots; the database was closed for %v", total, pauses)
}

// A member gives a snapshot only if it has a store directory, runs a view,
// and is not in the middle of giving or taking a directory for a view
// change. A refusal leaves the store open and nothing beside it.
func TestSnapshotRefused(t *testing.T) {
	refused := func(t *testing.T, s *Service, dir string) {
		t.Helper()
		snap, _, err := s.snapshot(t.Context())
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
		refused(t, recoveryPeer(t, "fresh", false, dir), dir)
	})
	t.Run("RAM only", func(t *testing.T) {
		s := recoveryPeer(t, "ram", true, "")
		connect(t, s).founded("ram")
		refused(t, s, "")
	})
	t.Run("store in memory", func(t *testing.T) {
		s := recoveryPeer(t, "nodisk", false, "")
		connect(t, s).founded("nodisk")
		refused(t, s, "")
	})
	for name, set := range map[string]func(s *Service){
		"giving its directory to a member": func(s *Service) { s.giving = true },
		"taking a member's directory":      func(s *Service) { s.taking = &Report{} },
		"store failed":                     func(s *Service) { s.storageErr = errors.New("disk") },
	} {
		t.Run(name, func(t *testing.T) {
			dir := filepath.Join(t.TempDir(), "db")
			s, _ := servingAlone(t, "member", dir)
			if err := s.onLoop(t.Context(), func() { set(s) }); err != nil {
				t.Fatal(err)
			}
			refused(t, s, dir)
			var open bool
			if err := s.onLoop(t.Context(), func() {
				open = s.disk.db != nil
				s.giving, s.taking = false, nil
			}); err != nil {
				t.Fatal(err)
			}
			if !open {
				t.Fatal("a refused snapshot closed the database")
			}
		})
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

// The member whose directory was pre-copied is asked first for the store:
// the pre-copy differs least from its files.
func TestPrecopyGiverIsAskedFirst(t *testing.T) {
	ids := []string{"a", "b", "c", "d"}
	if got := precopiedFirst(filepath.Join(t.TempDir(), "db"), ids); !slices.Equal(got, ids) {
		t.Fatalf("without a pre-copy the order changed: %v", got)
	}
	from := t.TempDir()
	if err := os.WriteFile(filepath.Join(from, "file.db"), []byte("x"), 0600); err != nil {
		t.Fatal(err)
	}
	for giver, want := range map[string][]string{
		"c":    {"c", "a", "b", "d"},
		"a":    {"a", "b", "c", "d"},
		"d":    {"d", "a", "b", "c"},
		"gone": {"a", "b", "c", "d"},
	} {
		joiner := filepath.Join(t.TempDir(), "joiner")
		plantPrecopy(t, joiner, from, giver)
		if got := precopiedFirst(joiner, slices.Clone(ids)); !slices.Equal(got, want) {
			t.Fatalf("pre-copy from %s: order %v, want %v", giver, got, want)
		}
	}
}

// What a pre-copy must never be: this node's store. A member's directory as
// of the middle of a view, opened by a node that was not in that view, would
// be taken for a witness of it (TestRecovery_StoreCopiedFromAnotherNodeIsUsed
// shows a copy made at rest being used that way), and the slots it lacks may
// have been validated and dropped by everyone since. So the pre-copy stays
// beside the store, and the node reports the store it has: here, nothing.
func TestPrecopyIsNotReportedAsTheStore(t *testing.T) {
	base := t.TempDir()
	giverDir := filepath.Join(base, "giver")
	g, n := servingAlone(t, "giver", giverDir)
	for i := range 10 {
		n.run("giver", Transaction{txPut(fmt.Sprintf("key-%d", i), "v")}, "giver")
	}
	snap, _, err := g.snapshot(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	joinerDir := filepath.Join(base, "joiner")
	plantPrecopy(t, joinerDir, snap, "giver")
	storesync.Discard(snap)

	// The node starts as it would after pre-copying: Clean, then open.
	if err := storesync.Clean(joinerDir); err != nil {
		t.Fatal(err)
	}
	j := recoveryPeer(t, "joiner", false, joinerDir)
	if storesync.PrecopyGiver(joinerDir) != "giver" {
		t.Fatal("starting the node removed its pre-copy")
	}
	both := connect(t, g, j)
	v2 := view(2, "giver", "joiner")
	v2.Tenure["joiner"] = Tenure{Epoch: 1, Version: 2}
	both.see(v2)
	var rep Report
	var ok bool
	if err := j.onLoop(t.Context(), func() { rep, ok = j.report(v2.View) }); err != nil || !ok {
		t.Fatalf("no report from the joiner: %v", err)
	}
	if rep.Held || len(rep.Seen) != 0 || len(rep.Pending) != 0 {
		t.Fatalf("a node with a pre-copy and an empty store reports holding view %s with %d origins seen", rep.Header.Short(), len(rep.Seen))
	}
}

// A member does not close its database for a snapshot that it would have to
// give up: where the files have to be copied and that would take longer than
// it allows, it refuses with its database open. Where the filesystem clones,
// the limit does not come into it.
func TestSnapshotRefusedWhereItWouldTakeTooLong(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "db")
	s, n := servingAlone(t, "giver", dir)
	for i := range 8 {
		n.run("giver", Transaction{txPut(fmt.Sprintf("large-%d", i), strings.Repeat("v", 64<<10))}, "giver")
	}
	_, pre, err := storesync.EstimateSnapshot(dir)
	if err != nil {
		t.Fatal(err)
	}
	closedAt := 0
	if err := s.onLoop(t.Context(), func() {
		s.whileClosed = func() { closedAt++ }
		s.snapshotLimit = time.Nanosecond
	}); err != nil {
		t.Fatal(err)
	}
	snap, _, err := s.snapshot(t.Context())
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
	var open bool
	var failed error
	var recorded int
	if err := s.onLoop(t.Context(), func() {
		open, failed, recorded = s.disk.db != nil, s.fatal(), s.lastSnapshot.Files
		s.snapshotLimit = time.Minute
	}); err != nil {
		t.Fatal(err)
	}
	if closedAt != 0 || !open || failed != nil || recorded != 0 {
		t.Fatalf("after a refusal: database closed %d times, open %t, error %v, %d files recorded as given", closedAt, open, failed, recorded)
	}
	if left, _ := filepath.Glob(dir + ".*"); len(left) != 0 {
		t.Fatalf("a refused snapshot left %v", left)
	}
	// With time enough, the same member gives it.
	snap, stats, err := s.snapshot(t.Context())
	if err != nil || closedAt != 1 || stats.Files == 0 {
		t.Fatalf("a snapshot with a minute to finish: %+v, %v", stats, err)
	}
	storesync.Discard(snap)
}
