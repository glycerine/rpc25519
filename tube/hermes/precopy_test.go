package hermes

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

// Pre-copy, the giver's side: Replica.beginSnapshot and Replica.endSnapshot,
// and the node's replay of the log. These tests need no network. The
// protocol between two nodes is tested in ../storesync, and a node that
// pre-copies and then joins a running tablespace in
// precopy_synctest_test.go and precopy_jsync_test.go.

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

// readStore opens a directory as the Hermes store it is, under another
// incarnation, checks YogaDB's own invariants on it, and returns the states
// it holds. Opening reads every key's two rows and fails if they disagree,
// which is what half of an update would look like.
func readStore(t *testing.T, dir string) map[string]*KeyState {
	t.Helper()
	now := time.Unix(100, 0)
	// A store has the lock file that says it is one. A copy of a
	// database's files alone does not.
	if f, err := os.OpenFile(filepath.Join(dir, "hermes.lock"), os.O_CREATE|os.O_WRONLY, 0600); err != nil {
		t.Fatal(err)
	} else {
		f.Close()
	}
	reader, err := NewReplica("reader-"+filepath.Base(dir), 0, func() time.Time { return now })
	if err == nil {
		err = reader.openStore(dir, "cluster", "table", false)
	}
	if err != nil {
		t.Fatalf("the directory does not open as a Hermes store: %v", err)
	}
	defer reader.stop()
	if bad := reader.disk.db.CheckIntegrity(); len(bad) != 0 {
		t.Fatalf("the database fails YogaDB's integrity check: %v", bad)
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

// A serving member's database in snapshot mode: its files are one moment of
// it, the moment it entered the mode, and stay that while the member reads
// and writes as before. Leaving the mode gives a log, and the files with the
// log replayed on them are the database as it was when it left. The member
// never stops serving, and its own store ends up holding everything.
func TestSnapshotModeGivesOneMomentAndALogOfTheRest(t *testing.T) {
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
	atBegin := accepted(r)

	store, files, err := r.beginSnapshot()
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
	id++
	diskOp(t, r, Request{Key: "small-11", ID: id, Kind: Put}) // deleted in it
	id++
	if got := diskOp(t, r, Request{Key: "large-5", ID: id}); got.Before == nil || len(got.Before.Value) != 64<<10 {
		t.Fatal("a value written before the snapshot cannot be read in it")
	}
	id++
	if got := diskOp(t, r, Request{Key: "during", ID: id}); got.Before == nil || string(got.Before.Value) != "the snapshot" {
		t.Fatal("a value written in snapshot mode cannot be read")
	}
	id++
	if got := diskOp(t, r, Request{Key: "small-11", ID: id}); got.Before != nil {
		t.Fatal("a key deleted in snapshot mode can still be read")
	}
	atEnd := accepted(r)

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

	logs := t.TempDir()
	var log []string
	if err := r.endSnapshot(keepIn(logs, &log)); err != nil {
		t.Fatal(err)
	}
	if len(log) == 0 {
		t.Fatal("leaving snapshot mode gave no log")
	}
	r.mu.Lock()
	frozen, open, failed := r.disk.frozen, r.disk.db != nil, r.storeErr
	r.mu.Unlock()
	if frozen || !open || failed != nil {
		t.Fatalf("after the snapshot: in snapshot mode %t, database open %t, store error %v", frozen, open, failed)
	}
	if left := append(snapshotLeft(dir), beside(dir)...); len(left) != 0 {
		t.Fatalf("left of the snapshot in or beside the store: %v", left)
	}

	// And on, in ordinary mode again.
	put("after", "the snapshot")
	put("small-01", "rewritten after the snapshot")
	id++
	if got := diskOp(t, r, Request{Key: "during", ID: id}); got.Before == nil || string(got.Before.Value) != "the snapshot" {
		t.Fatal("a value written in snapshot mode cannot be read after it")
	}

	// The files alone are the store as it was when it entered the mode.
	if err := sameStates(readStore(t, first), atBegin); err != nil {
		t.Fatalf("the frozen files are not the store at the moment it entered snapshot mode: %v", err)
	}
	// With the log replayed, they are the store as it was when it left.
	if err := replayLog(second, log); err != nil {
		t.Fatalf("replaying the log on a copy of the frozen files: %v", err)
	}
	if err := sameStates(readStore(t, second), atEnd); err != nil {
		t.Fatalf("the frozen files with the log replayed are not the store at the moment it left snapshot mode: %v", err)
	}
	// A log is for the files it was made from, as they were pushed.
	if err := replayLog(readStoreCopy(t, first), log); err == nil {
		t.Fatal("a log was replayed on a database that had been opened and written to since it was copied")
	}
	// And the member's own store is what it has accepted: a restart finds it.
	want := accepted(r)
	r.stop()
	if err := sameStates(readStore(t, dir), want); err != nil {
		t.Fatalf("the store after a snapshot: %v", err)
	}
}

// readStoreCopy returns dir, which readStore has opened as a store and so
// written to.
func readStoreCopy(t *testing.T, dir string) string {
	t.Helper()
	if _, err := os.Stat(filepath.Join(dir, "hermes.lock")); err != nil {
		t.Fatalf("%s was not opened as a store: %v", dir, err)
	}
	return dir
}

// beside lists what lies beside the store at dir.
func beside(dir string) []string {
	left, _ := filepath.Glob(dir + ".*")
	return left
}

// Pre-copies are given while the member takes writes. Each time, the frozen
// files with the log replayed must be a database that opens, in which every
// key holds a value its writer wrote: none older than what had been
// acknowledged when the member left snapshot mode. The frozen files alone
// hold nothing older than what had been acknowledged when it entered. And no
// write fails or finds the database closed.
func TestPrecopiesWhileTheMemberTakesWrites(t *testing.T) {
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
		_, files, err := r.beginSnapshot()
		if err != nil {
			t.Fatalf("round %d: %v", round, err)
		}
		afterBegin := load()
		frozen := copyFiles(t, files)
		// The push takes a while: every writer gets two more writes
		// acknowledged by a database that is in snapshot mode.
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
				t.Fatalf("round %d: a write failed while the database was in snapshot mode: %v", round, err)
			default:
			}
			if time.Now().After(deadline) {
				t.Fatalf("round %d: the writers stopped while the database was in snapshot mode: %v acknowledged, %v when it entered", round, now, afterBegin)
			}
		}
		pushed := copyFiles(t, files)
		beforeEnd := load()
		var log []string
		if err := r.endSnapshot(keepIn(t.TempDir(), &log)); err != nil {
			t.Fatalf("round %d: %v", round, err)
		}
		afterEnd := load()
		if err := replayLog(pushed, log); err != nil {
			t.Fatalf("round %d: replaying the log: %v", round, err)
		}
		image, caught := readStore(t, frozen), readStore(t, pushed)
		for w := range writers {
			// One write may be accepted and not yet acknowledged.
			if n := counter(image, w); n < beforeBegin[w] || n > afterBegin[w]+1 {
				t.Fatalf("round %d: the frozen files hold write %d of writer %d; %d were acknowledged before the member entered snapshot mode and %d after",
					round, n, w, beforeBegin[w], afterBegin[w])
			}
			n := counter(caught, w)
			if n < beforeEnd[w] || n > afterEnd[w]+1 || n < last[w] {
				t.Fatalf("round %d: with the log replayed the files hold write %d of writer %d; %d were acknowledged before the member left snapshot mode, %d after, and the round before held %d",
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
		t.Fatalf("a write failed while pre-copies were given: %v", err)
	default:
	}
	r.mu.Lock()
	failed := r.storeErr
	r.mu.Unlock()
	if failed != nil {
		t.Fatalf("the store failed: %v", failed)
	}
	if left := append(snapshotLeft(dir), beside(dir)...); len(left) != 0 {
		t.Fatalf("left in or beside the store: %v", left)
	}
	total := int64(0)
	for w := range writers {
		total += acked[w].Load()
	}
	if inMode < 6*writers*2 {
		t.Fatalf("%d writes were acknowledged while the database was in snapshot mode; want two of each writer in each round", inMode)
	}
	t.Logf("%d writes acknowledged across six pre-copies, %d of them while the database was in snapshot mode", total, inMode)
}

// A replica puts its database into snapshot mode only if it has a store
// directory, has installed a view, is not in the middle of giving or taking
// a directory for a view change, and is not in the mode already. A refusal
// leaves the store open, in ordinary mode, and nothing beside it.
func TestSnapshotModeRefused(t *testing.T) {
	now := time.Unix(100, 0)
	refused := func(t *testing.T, r *Replica, dir string) {
		t.Helper()
		store, files, err := r.beginSnapshot()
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
			db, frozen := r.disk.db, r.disk.frozen
			r.giving, r.taking = false, nil
			r.mu.Unlock()
			if db == nil || frozen {
				t.Fatalf("after a refusal: database open %t, in snapshot mode %t", db != nil, frozen)
			}
			if err := inNoSnapshot(db); err != nil {
				t.Fatal(err)
			}
		})
	}
	t.Run("stopped", func(t *testing.T) {
		dir := filepath.Join(t.TempDir(), "db")
		r := servingAlone(t, dir, "member", &now)
		r.stop()
		refused(t, r, "")
		if err := r.endSnapshot(storesync.RemoveLog); !errors.Is(err, ErrUnavailable) {
			t.Fatalf("endSnapshot on a stopped replica: %v", err)
		}
	})
	t.Run("in snapshot mode already", func(t *testing.T) {
		dir := filepath.Join(t.TempDir(), "db")
		r := servingAlone(t, dir, "member", &now)
		if _, _, err := r.beginSnapshot(); err != nil {
			t.Fatal(err)
		}
		if _, _, err := r.beginSnapshot(); !errors.Is(err, ErrUnavailable) {
			t.Fatalf("a second beginSnapshot: %v", err)
		}
		if !r.inSnapshot() {
			t.Fatal("the refusal took the database out of snapshot mode")
		}
		if err := r.endSnapshot(storesync.RemoveLog); err != nil {
			t.Fatal(err)
		}
		// Out of the mode there is nothing to end.
		if err := r.endSnapshot(storesync.RemoveLog); !errors.Is(err, ErrUnavailable) {
			t.Fatalf("endSnapshot outside snapshot mode: %v", err)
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
	now := time.Unix(100, 0)
	dir := filepath.Join(t.TempDir(), "db")
	r := servingAlone(t, dir, "member", &now)
	r.mu.Lock()
	view := r.data.View
	r.mu.Unlock()
	gives := func() bool {
		_, _, ok := r.beginGive("member", view)
		if ok {
			r.endGive()
		}
		return ok
	}
	// A newer view, in which this member would be given another's directory.
	next := Roster{View: tube.RMVersionTuple{CzarLeaseEpoch: 1, WithinCzarVersion: 2, CzarLeaseUntilTm: now.Add(time.Hour)},
		Members: map[string]string{"member": "member", "other": "other"}, Routes: map[string]string{"other": "tcp://other"},
		Tenure: map[string]Tenure{"member": {Epoch: 1, Founder: true}, "other": {Epoch: 1}}}
	asked := 0
	net := recovery{expect: func(string) {}, sync: func(context.Context, string, string, tube.RMVersionTuple, string) (int64, error) {
		asked++
		return 0, errors.New("the other member has nothing to give")
	}}
	takes := func() (askedNow bool) {
		before := asked
		replaced, err := r.takeDir(t.Context(), next, Plan{}, Report{}, []string{"other"}, net)
		if replaced || err != nil {
			t.Fatalf("takeDir: replaced %t, %v", replaced, err)
		}
		return asked > before
	}

	if !gives() {
		t.Fatal("a member in ordinary mode that holds the view's image did not give its directory")
	}
	if _, _, err := r.beginSnapshot(); err != nil {
		t.Fatal(err)
	}
	r.mu.Lock()
	handle := r.disk.db
	r.mu.Unlock()
	if gives() {
		t.Fatal("a member gave its directory while its database was in snapshot mode")
	}
	r.Observe(next)
	if takes() {
		t.Fatal("a member closed its database, to have its directory replaced, while it was in snapshot mode")
	}
	r.mu.Lock()
	same, giving, taking := r.disk.db == handle, r.giving, r.taking
	r.mu.Unlock()
	if !same || giving || taking != nil {
		t.Fatalf("the database handle changed in snapshot mode: same %t, giving %t, taking %v", same, giving, taking != nil)
	}
	if err := r.endSnapshot(storesync.RemoveLog); err != nil {
		t.Fatal(err)
	}
	if !takes() {
		t.Fatal("a member in ordinary mode did not ask for a directory it needs")
	}
	r.mu.Lock()
	open, failed := r.disk.db != nil, r.storeErr
	r.mu.Unlock()
	if !open || failed != nil {
		t.Fatalf("after a take that no member served: database open %t, store error %v", open, failed)
	}
}

// A member that stops while its database is in snapshot mode leaves it
// there: the mode survives the process. The next process to open the store
// takes it out of the mode before it does anything else, and finds
// everything that was written in it. Nobody will replay that log, and it is
// removed.
func TestStoreLeftInSnapshotModeIsTakenOutOfItWhenOpened(t *testing.T) {
	now := time.Unix(100, 0)
	dir := filepath.Join(t.TempDir(), "db")
	r := servingAlone(t, dir, "giver", &now)
	for i := range 20 {
		diskOp(t, r, Request{Key: fmt.Sprintf("before-%02d", i), ID: uint64(i + 1), Kind: Put, Write: Bytes(strings.Repeat("b", 1000+i))})
	}
	if _, _, err := r.beginSnapshot(); err != nil {
		t.Fatal(err)
	}
	for i := range 20 {
		diskOp(t, r, Request{Key: fmt.Sprintf("during-%02d", i), ID: uint64(100 + i), Kind: Put, Write: Bytes(strings.Repeat("d", 1000+i))})
	}
	diskOp(t, r, Request{Key: "before-03", ID: 200, Kind: Put}) // deleted in snapshot mode
	want := accepted(r)
	r.stop()
	if left := snapshotLeft(dir); len(left) == 0 {
		t.Fatal("a database closed in snapshot mode kept no log: the mode did not survive, and the test tests nothing")
	}

	next := diskReplica(t, dir, "next-incarnation", &now)
	next.mu.Lock()
	db, frozen := next.disk.db, next.disk.frozen
	next.mu.Unlock()
	if frozen {
		t.Fatal("a store that was just opened says it is giving a pre-copy")
	}
	if err := inNoSnapshot(db); err != nil {
		t.Fatalf("the reopened store: %v", err)
	}
	if left := append(snapshotLeft(dir), beside(dir)...); len(left) != 0 {
		t.Fatalf("left in or beside the reopened store: %v", left)
	}
	if err := sameStates(accepted(next), want); err != nil {
		t.Fatalf("the reopened store does not hold what was accepted in snapshot mode: %v", err)
	}
	// And once more, as the same store opened a third time.
	next.stop()
	if err := sameStates(readStore(t, dir), want); err != nil {
		t.Fatalf("the store opened again: %v", err)
	}
}

// A member gives one pre-copy at a time. If it could not take its database
// out of snapshot mode at the end of one, the next one that is asked of it
// does that first, and then begins its own.
func TestSnapshotLeftByARoundIsEndedByTheNext(t *testing.T) {
	now := time.Unix(100, 0)
	dir := filepath.Join(t.TempDir(), "db")
	r := servingAlone(t, dir, "giver", &now)
	s := &Service{replica: r}
	diskOp(t, r, Request{Key: "a", ID: 1, Kind: Put, Write: Bytes("before")})
	if _, _, err := s.beginPrecopy(t.Context()); err != nil {
		t.Fatal(err)
	}
	diskOp(t, r, Request{Key: "a", ID: 2, Kind: Put, Write: Bytes("in the first snapshot")})
	// The round ends without having ended its snapshot.
	_, files, err := s.beginPrecopy(t.Context())
	if err != nil {
		t.Fatalf("the round after one that left its snapshot: %v", err)
	}
	// What the second snapshot froze holds what was written in the first.
	if got := readStore(t, copyFiles(t, files))["a"]; got == nil || string(got.Value.Value) != "in the first snapshot" {
		t.Fatalf("the files of the second snapshot hold %+v for a key written in the first", got)
	}
	var log []string
	if err := s.endPrecopy(t.Context(), keepIn(t.TempDir(), &log)); err != nil || len(log) == 0 {
		t.Fatalf("ending the second snapshot: %d files of log, %v", len(log), err)
	}
	if r.inSnapshot() {
		t.Fatal("the database is still in snapshot mode")
	}
	if left := append(snapshotLeft(dir), beside(dir)...); len(left) != 0 {
		t.Fatalf("left in or beside the store: %v", left)
	}
}

// The member whose directory was pre-copied is asked first for the store:
// the pre-copy differs least from its files.
func TestPrecopyGiverIsAskedFirst(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "db")
	ids := []string{"a", "b", "c", "d"}
	if got := precopiedFirst(dir, ids); !slices.Equal(got, ids) {
		t.Fatalf("without a pre-copy the order changed: %v", got)
	}
	// Make pre-copies the way a round leaves them: a member's frozen files.
	now := time.Unix(100, 0)
	r := servingAlone(t, dir, "c", &now)
	_, files, err := r.beginSnapshot()
	if err != nil {
		t.Fatal(err)
	}
	from := copyFiles(t, files)
	if err := r.endSnapshot(storesync.RemoveLog); err != nil {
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
