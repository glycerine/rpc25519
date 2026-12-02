package zeusdb

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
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
	"github.com/glycerine/yogadb"
)

// Pre-copy, the giver's side: Service.beginSnapshot and Service.endSnapshot,
// and the node's replay of the log. These tests need no network. The
// protocol between two nodes is tested in ../storesync, and a node that
// pre-copies and then joins a running tablespace in
// precopy_synctest_test.go and precopy_jsync_test.go.

// servingAlone is a member on a store at dir that runs a view of itself.
func servingAlone(t *testing.T, id, dir string) (*Service, *recoveryNet) {
	t.Helper()
	s := recoveryPeer(t, id, false, dir)
	n := connect(t, s)
	n.founded(id)
	return s, n
}

// readStore opens a directory as the ZeusDB store it is, under another
// incarnation, checks YogaDB's own invariants on it, and returns what it
// holds.
func readStore(t *testing.T, dir string) Snapshot {
	t.Helper()
	// A store has the lock file that says it is one. A copy of a
	// database's files alone does not.
	if f, err := os.OpenFile(filepath.Join(dir, "zeusdb.lock"), os.O_CREATE|os.O_WRONLY, 0600); err != nil {
		t.Fatal(err)
	} else {
		f.Close()
	}
	d, err := openStore("reader-"+filepath.Base(dir), dir, "cluster", "table", false)
	if err != nil {
		t.Fatalf("the directory does not open as a ZeusDB store: %v", err)
	}
	defer d.close()
	if bad := d.db.CheckIntegrity(); len(bad) != 0 {
		t.Fatalf("the database fails YogaDB's integrity check: %v", bad)
	}
	full, err := d.snapshot(true)
	if err != nil {
		t.Fatalf("the store cannot be read: %v", err)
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

// copyFiles copies files, wherever they are, into a new directory, as a push
// does, and returns it.
func copyFiles(t *testing.T, files []string) string {
	t.Helper()
	dir := filepath.Join(t.TempDir(), "copy")
	if err := os.Mkdir(dir, 0700); err != nil {
		t.Fatal(err)
	}
	for _, f := range files {
		b, err := os.ReadFile(f)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, filepath.Base(f)), b, 0600); err != nil {
			t.Fatal(err)
		}
	}
	return dir
}

// keepIn is the keep of an endSnapshot that moves the log into dir, in
// order, as a giver does. got receives the new paths.
func keepIn(dir string, got *[]string) func(log []string) error {
	return func(log []string) error {
		for i, p := range log {
			to := filepath.Join(dir, fmt.Sprintf("%04d.log", i))
			if err := os.Rename(p, to); err != nil {
				return err
			}
			*got = append(*got, to)
		}
		return nil
	}
}

// snapshotLeft lists what YogaDB keeps in a store directory for a snapshot:
// what it logs in the mode, and the log it hands over at the end of it.
func snapshotLeft(dir string) (left []string) {
	for _, pattern := range []string{"YOGA-SNAPSHOT-WAL-*", ".yoga-snapshot-*"} {
		found, _ := filepath.Glob(filepath.Join(dir, pattern))
		left = append(left, found...)
	}
	return left
}

// everInSnapshot reports whether the database in dir has been in snapshot
// mode: YogaDB keeps a record of the mode beside the database's files from
// the first time on.
func everInSnapshot(dir string) bool {
	_, err := os.Stat(filepath.Join(dir, "FLEXDB.SNAPSHOT.STATE"))
	return err == nil
}

// inNoSnapshot reports an error unless the database is in ordinary mode.
func inNoSnapshot(db *yogadb.FlexDB) error {
	_, err := db.EndSnapshot()
	if errors.Is(err, yogadb.ErrNoSnapshot) || errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	return fmt.Errorf("EndSnapshot says %v; want that the database is in no snapshot", err)
}

// beside lists what lies beside the store at dir.
func beside(dir string) []string {
	left, _ := filepath.Glob(dir + ".*")
	return left
}

// state reads, on the event loop, what a member's store says of itself.
func state(t *testing.T, s *Service) (db *yogadb.FlexDB, frozen bool, failed error) {
	t.Helper()
	if err := s.onLoop(t.Context(), func() { db, frozen, failed = s.disk.db, s.disk.frozen, s.fatal() }); err != nil {
		t.Fatal(err)
	}
	return
}

// A serving member's database in snapshot mode: its files are one moment of
// it, the moment it entered the mode, and stay that while the member runs
// transactions as before. Leaving the mode gives a log, and the files with
// the log replayed on them are the database as it was when it left. The
// member never stops serving, and its own store ends up holding everything.
func TestSnapshotModeGivesOneMomentAndALogOfTheRest(t *testing.T) {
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
	_, atBegin := n.records("giver")

	store, files, err := s.beginSnapshot(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if store != dir || len(files) == 0 {
		t.Fatalf("snapshot of %q: %d files", store, len(files))
	}
	for _, f := range files {
		if !filepath.IsAbs(f) || filepath.Dir(f) != dir {
			t.Fatalf("frozen file %q is not a file of the store at %q", f, dir)
		}
	}
	first := copyFiles(t, files)

	// The member serves on, on a database that is in snapshot mode.
	put("small-00", "rewritten in snapshot mode")
	put("large-3", strings.Repeat("z", 64<<10))
	put("during", "the snapshot")
	n.run("giver", Transaction{{Kind: Delete, Key: "small-11"}}, "giver")
	n.run("giver", Transaction{txPut("pair-left", "2"), txPut("pair-right", "2")}, "giver")
	got := n.run("giver", Transaction{txGet("large-5"), txGet("during"), txGet("small-11")}, "giver")
	if got.Before[0] == nil || len(got.Before[0].Val) != 64<<10 || got.Before[1] == nil || string(got.Before[1].Val) != "the snapshot" || got.Before[2] != nil {
		t.Fatal("the member does not read what it wrote before and in snapshot mode")
	}
	_, atEnd := n.records("giver")

	// Its files have stood still through all of that.
	second := copyFiles(t, files)
	for _, f := range files {
		name := filepath.Base(f)
		a, _ := os.ReadFile(filepath.Join(first, name))
		b, _ := os.ReadFile(filepath.Join(second, name))
		if string(a) != string(b) {
			t.Fatalf("%s changed while the database was in snapshot mode (%d bytes, then %d)", name, len(a), len(b))
		}
	}

	var log []string
	if err := s.endSnapshot(t.Context(), keepIn(t.TempDir(), &log)); err != nil {
		t.Fatal(err)
	}
	if len(log) == 0 {
		t.Fatal("leaving snapshot mode gave no log")
	}
	if db, frozen, failed := state(t, s); frozen || db == nil || failed != nil {
		t.Fatalf("after the snapshot: in snapshot mode %t, database open %t, error %v", frozen, db != nil, failed)
	}
	if left := append(snapshotLeft(dir), beside(dir)...); len(left) != 0 {
		t.Fatalf("left of the snapshot in or beside the store: %v", left)
	}

	// And on, in ordinary mode again.
	put("after", "the snapshot")
	n.run("giver", Transaction{txPut("pair-left", "3"), txPut("pair-right", "3")}, "giver")
	got = n.run("giver", Transaction{txGet("during"), txGet("after")}, "giver")
	if got.Before[0] == nil || string(got.Before[0].Val) != "the snapshot" || got.Before[1] == nil {
		t.Fatal("the member does not read what it wrote in and after snapshot mode")
	}

	// The files alone are the store as it was when it entered the mode.
	if err := sameRecords(readStore(t, first).Keys, atBegin); err != nil {
		t.Fatalf("the frozen files are not the store at the moment it entered snapshot mode: %v", err)
	}
	// With the log replayed, they are the store as it was when it left.
	if err := replayLog(second, log); err != nil {
		t.Fatalf("replaying the log on a copy of the frozen files: %v", err)
	}
	if err := sameRecords(readStore(t, second).Keys, atEnd); err != nil {
		t.Fatalf("the frozen files with the log replayed are not the store at the moment it left snapshot mode: %v", err)
	}
	// A log is for the files it was made from, as they were pushed: first
	// has been opened as a store since, and written to.
	if err := replayLog(first, log); err == nil {
		t.Fatal("a log was replayed on a database that had been written to since it was copied")
	}
	// And the member's own store is what it has published.
	memory, stored := n.records("giver")
	if err := sameRecords(stored, memory); err != nil {
		t.Fatalf("the store after a snapshot is not what the member holds: %v", err)
	}
}

// Pre-copies are given while the member takes transactions. Each time, the
// frozen files with the log replayed must be a database that opens, in which
// every writer's two records agree (they are written by one transaction),
// with nothing older than what had been answered when the member left
// snapshot mode. The frozen files alone hold nothing older than what had
// been answered when it entered. And no transaction fails or finds the
// database closed.
func TestPrecopiesWhileTheMemberTakesTransactions(t *testing.T) {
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
			t.Fatalf("the database holds half of a transaction of writer %d", w)
		}
		head, _, _ := strings.Cut(string(left.Val), ":")
		n, err := strconv.ParseInt(head, 10, 64)
		if err != nil {
			t.Fatalf("writer %d's record holds bytes it never wrote: %q", w, head)
		}
		return n
	}
	load := func() (n [writers]int64) {
		for w := range writers {
			n[w] = acked[w].Load()
		}
		return n
	}
	var last [writers]int64
	inMode := int64(0)
	for round := range 6 {
		beforeBegin := load()
		_, files, err := s.beginSnapshot(t.Context())
		if err != nil {
			t.Fatalf("round %d: %v", round, err)
		}
		afterBegin := load()
		frozen := copyFiles(t, files)
		// The push takes a while: every writer gets two more transactions
		// answered by a database that is in snapshot mode.
		for deadline := time.Now().Add(time.Minute); ; time.Sleep(time.Millisecond) {
			now, behind := load(), false
			for w := range writers {
				behind = behind || now[w] < afterBegin[w]+2
			}
			if !behind {
				break
			}
			select {
			case err := <-fail:
				t.Fatalf("round %d: a transaction failed while the database was in snapshot mode: %v", round, err)
			default:
			}
			if time.Now().After(deadline) {
				t.Fatalf("round %d: the writers stopped while the database was in snapshot mode: %v answered, %v when it entered", round, now, afterBegin)
			}
		}
		pushed := copyFiles(t, files)
		beforeEnd := load()
		var log []string
		if err := s.endSnapshot(t.Context(), keepIn(t.TempDir(), &log)); err != nil {
			t.Fatalf("round %d: %v", round, err)
		}
		afterEnd := load()
		if err := replayLog(pushed, log); err != nil {
			t.Fatalf("round %d: replaying the log: %v", round, err)
		}
		image, caught := readStore(t, frozen).Keys, readStore(t, pushed).Keys
		for w := range writers {
			// One transaction may be installed and not yet answered.
			if n := counter(image, w); n < beforeBegin[w] || n > afterBegin[w]+1 {
				t.Fatalf("round %d: the frozen files hold transaction %d of writer %d; %d were answered before the member entered snapshot mode and %d after",
					round, n, w, beforeBegin[w], afterBegin[w])
			}
			n := counter(caught, w)
			if n < beforeEnd[w] || n > afterEnd[w]+1 || n < last[w] {
				t.Fatalf("round %d: with the log replayed the files hold transaction %d of writer %d; %d were answered before the member left snapshot mode, %d after, and the round before held %d",
					round, n, w, beforeEnd[w], afterEnd[w], last[w])
			}
			last[w] = n
			inMode += beforeEnd[w] - afterBegin[w]
		}
		time.Sleep(5 * time.Millisecond)
	}
	close(stop)
	wg.Wait()
	select {
	case err := <-fail:
		t.Fatalf("a transaction failed while pre-copies were given: %v", err)
	default:
	}
	if _, _, failed := state(t, s); failed != nil {
		t.Fatalf("the member failed: %v", failed)
	}
	if left := append(snapshotLeft(dir), beside(dir)...); len(left) != 0 {
		t.Fatalf("left in or beside the store: %v", left)
	}
	total := int64(0)
	for w := range writers {
		total += acked[w].Load()
	}
	if inMode < 6*writers*2 {
		t.Fatalf("%d transactions were answered while the database was in snapshot mode; want two of each writer in each round", inMode)
	}
	t.Logf("%d transactions answered across six pre-copies, %d of them while the database was in snapshot mode", total, inMode)
}

// A member puts its database into snapshot mode only if it has a store
// directory, runs a view, is not in the middle of giving or taking a
// directory for a view change, and is not in the mode already. A refusal
// leaves the store open, in ordinary mode, and nothing beside it.
func TestSnapshotModeRefused(t *testing.T) {
	refused := func(t *testing.T, s *Service, dir string) {
		t.Helper()
		store, files, err := s.beginSnapshot(t.Context())
		if !errors.Is(err, ErrUnavailable) || store != "" || files != nil {
			t.Fatalf("beginSnapshot gave %q, %d files, %v; want a refusal", store, len(files), err)
		}
		if dir != "" {
			if left := append(snapshotLeft(dir), beside(dir)...); len(left) != 0 {
				t.Fatalf("a refusal left %v", left)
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
		if err := s.endSnapshot(t.Context(), storesync.RemoveLog); !errors.Is(err, ErrUnavailable) {
			t.Fatalf("endSnapshot on a replica without a store: %v", err)
		}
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
			var db *yogadb.FlexDB
			var frozen bool
			if err := s.onLoop(t.Context(), func() {
				db, frozen = s.disk.db, s.disk.frozen
				s.giving, s.taking = false, nil
			}); err != nil {
				t.Fatal(err)
			}
			if db == nil || frozen {
				t.Fatalf("after a refusal: database open %t, in snapshot mode %t", db != nil, frozen)
			}
			if err := inNoSnapshot(db); err != nil {
				t.Fatal(err)
			}
		})
	}
	t.Run("in snapshot mode: the snapshot that was left is ended first", func(t *testing.T) {
		// A member gives one pre-copy at a time. A database found in snapshot
		// mode at the start of a round was left there by a round that could
		// not end it; nothing else would.
		dir := filepath.Join(t.TempDir(), "db")
		s, n := servingAlone(t, "member", dir)
		n.run("member", Transaction{txPut("a", "before")}, "member")
		if _, _, err := s.beginSnapshot(t.Context()); err != nil {
			t.Fatal(err)
		}
		n.run("member", Transaction{txPut("a", "in the first snapshot")}, "member")
		_, files, err := s.beginSnapshot(t.Context())
		if err != nil {
			t.Fatalf("the round after one that left its snapshot: %v", err)
		}
		// What the second snapshot froze holds what was written in the first.
		if got := readStore(t, copyFiles(t, files)).Keys["a"]; got == nil || string(got.Val) != "in the first snapshot" {
			t.Fatalf("the files of the second snapshot hold %+v for a record written in the first", got)
		}
		var log []string
		if err := s.endSnapshot(t.Context(), keepIn(t.TempDir(), &log)); err != nil || len(log) == 0 {
			t.Fatalf("ending the second snapshot: %d files of log, %v", len(log), err)
		}
		// Out of the mode there is nothing to end.
		if err := s.endSnapshot(t.Context(), storesync.RemoveLog); !errors.Is(err, ErrUnavailable) {
			t.Fatalf("endSnapshot outside snapshot mode: %v", err)
		}
		if _, frozen, failed := state(t, s); frozen || failed != nil {
			t.Fatalf("in snapshot mode %t, error %v", frozen, failed)
		}
		if left := append(snapshotLeft(dir), beside(dir)...); len(left) != 0 {
			t.Fatalf("left in or beside the store: %v", left)
		}
	})
}

// While its database is in snapshot mode a member does not close it: closed
// in that mode, the directory holds an earlier moment and a log, not the
// database. So it does not give its directory to a member at a view change,
// and does not have its own replaced. It does both before and after.
func TestMemberInSnapshotModeKeepsItsDatabaseOpen(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "db")
	s, _ := servingAlone(t, "member", dir)
	var founded tube.RMVersionTuple
	gives := func() (ok bool) {
		if err := s.onLoop(t.Context(), func() { ok = s.canGive("member", founded) }); err != nil {
			t.Fatal(err)
		}
		return ok
	}
	if err := s.onLoop(t.Context(), func() { founded = s.m.roster.View }); err != nil {
		t.Fatal(err)
	}
	// A newer view, in which this member would be given another's directory.
	next := view(founded.WithinCzarVersion+1, "member", "other")
	asked := 0
	s.sync = func(context.Context, string, string, tube.RMVersionTuple, string) (int64, error) {
		asked++
		return 0, errors.New("the other member has nothing to give")
	}
	takes := func() (askedNow bool) {
		before := asked
		replaced, err := s.takeDir(t.Context(), next, Plan{}, Report{}, []string{"other"})
		if replaced || err != nil {
			t.Fatalf("takeDir: replaced %t, %v", replaced, err)
		}
		return asked > before
	}

	if !gives() {
		t.Fatal("a member in ordinary mode that holds the view's image would not give its directory")
	}
	if _, _, err := s.beginSnapshot(t.Context()); err != nil {
		t.Fatal(err)
	}
	handle, _, _ := state(t, s)
	if gives() {
		t.Fatal("a member would give its directory while its database is in snapshot mode")
	}
	if err := s.onLoop(t.Context(), func() { s.observe(next) }); err != nil {
		t.Fatal(err)
	}
	if takes() {
		t.Fatal("a member closed its database, to have its directory replaced, while it was in snapshot mode")
	}
	if db, frozen, failed := state(t, s); db != handle || !frozen || failed != nil {
		t.Fatalf("the database in snapshot mode: same handle %t, in the mode %t, error %v", db == handle, frozen, failed)
	}
	// It leaves the mode though it runs no view any more.
	if err := s.endSnapshot(t.Context(), storesync.RemoveLog); err != nil {
		t.Fatal(err)
	}
	if !takes() {
		t.Fatal("a member in ordinary mode did not ask for a directory it needs")
	}
	if db, frozen, failed := state(t, s); db == nil || frozen || failed != nil {
		t.Fatalf("after a take that no member served: database open %t, in snapshot mode %t, error %v", db != nil, frozen, failed)
	}
}

// A member that stops while its database is in snapshot mode leaves it
// there: the mode survives the process. The next process to open the store
// takes it out of the mode before it does anything else, and finds
// everything that was written in it. Nobody will replay that log, and it is
// removed.
func TestStoreLeftInSnapshotModeIsTakenOutOfItWhenOpened(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "db")
	want := map[string]*Value{}
	t.Run("a member stops in snapshot mode", func(t *testing.T) {
		s, n := servingAlone(t, "giver", dir)
		for i := range 20 {
			n.run("giver", Transaction{txPut(fmt.Sprintf("before-%02d", i), strings.Repeat("b", 1000+i))}, "giver")
		}
		if _, _, err := s.beginSnapshot(t.Context()); err != nil {
			t.Fatal(err)
		}
		for i := range 20 {
			n.run("giver", Transaction{txPut(fmt.Sprintf("during-%02d", i), strings.Repeat("d", 1000+i))}, "giver")
		}
		n.run("giver", Transaction{{Kind: Delete, Key: "before-03"}}, "giver")
		want, _ = n.records("giver")
		// The subtest's cleanup stops the member and closes its store.
	})
	if len(want) != 39 {
		t.Fatalf("the member held %d records", len(want))
	}
	if left := snapshotLeft(dir); len(left) == 0 {
		t.Fatal("a database closed in snapshot mode kept no log: the mode did not survive, and the test tests nothing")
	}

	d, err := openStore("next-incarnation", dir, "cluster", "table", false)
	if err != nil {
		t.Fatalf("opening a store that was left in snapshot mode: %v", err)
	}
	if d.frozen {
		t.Fatal("a store that was just opened says it is giving a pre-copy")
	}
	if err := inNoSnapshot(d.db); err != nil {
		t.Fatalf("the reopened store: %v", err)
	}
	if left := append(snapshotLeft(dir), beside(dir)...); len(left) != 0 {
		t.Fatalf("left in or beside the reopened store: %v", left)
	}
	full, err := d.snapshot(true)
	if err != nil {
		t.Fatal(err)
	}
	if err := sameRecords(full.Keys, want); err != nil {
		t.Fatalf("the reopened store does not hold what was published in snapshot mode: %v", err)
	}
	d.close()
	// And once more, as the same store opened a third time.
	if err := sameRecords(readStore(t, dir).Keys, want); err != nil {
		t.Fatalf("the store opened again: %v", err)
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
	// What a round leaves the node: the member's frozen files, with its log
	// replayed.
	_, files, err := g.beginSnapshot(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	pre := copyFiles(t, files)
	n.run("giver", Transaction{txPut("key-3", "written while the files were pushed")}, "giver")
	var log []string
	if err := g.endSnapshot(t.Context(), keepIn(t.TempDir(), &log)); err != nil {
		t.Fatal(err)
	}
	if err := replayLog(pre, log); err != nil {
		t.Fatal(err)
	}
	joinerDir := filepath.Join(base, "joiner")
	plantPrecopy(t, joinerDir, pre, "giver")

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
