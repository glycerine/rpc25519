package storesync

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/glycerine/yogadb"
)

// The protocol with the database it is for. These are the calls that Hermes
// and ZeusDB make, without their stores around them.

func yogaConfig() *yogadb.Config { return &yogadb.Config{AutoVacuumPct: 0.2} }

func openYoga(t *testing.T, dir string) *yogadb.FlexDB {
	t.Helper()
	db, err := yogadb.OpenFlexDB(dir, yogaConfig())
	if err != nil {
		t.Fatal(err)
	}
	db.AllowReads()
	return db
}

// leaveYoga is what a data plane's End does around EndSnapshot.
func leaveYoga(db *yogadb.FlexDB, keep func(log []string) error) error {
	log, err := db.EndSnapshot()
	if errors.Is(err, yogadb.ErrNoSnapshot) || errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	err = keep(log)
	for _, p := range log {
		os.Remove(filepath.Dir(p))
	}
	return err
}

func replayYoga(dir string, log []string) error {
	cfg := yogaConfig()
	cfg.AutoVacuumPct, cfg.DisableBackgroundFlush = 0, true
	db, err := yogadb.OpenFlexDB(dir, cfg)
	if err != nil {
		return err
	}
	db.AllowReads()
	err = db.InjestSnapshotWAL(log)
	db.Close()
	return err
}

func yogaKey(i int) string { return fmt.Sprintf("key-%08d", i) }

// yogaValue is small for seven keys of eight and, for the eighth, large
// enough that YogaDB keeps it outside the key's row, in a file of its own
// that it syncs at every write.
func yogaValue(i int) []byte {
	if i%8 != 0 {
		return []byte(fmt.Sprintf("value of %d", i))
	}
	return []byte(noise(200+i%1000, uint64(i)))
}

// held returns how many of the keys 0, 1, 2, ... the database in dir holds,
// after checking that it holds them without a gap and with their values:
// that it is one moment of a database that was written to in that order.
func held(t *testing.T, dir string, upTo int) int {
	t.Helper()
	db := openYoga(t, dir)
	defer db.Close()
	n := -1
	for i := range upTo {
		v, found, _, _, err := db.Get(yogaKey(i))
		if err != nil {
			t.Fatal(err)
		}
		switch {
		case found && n >= 0:
			t.Fatalf("the database holds key %d and not key %d: it is no one moment of its giver", i, n)
		case found && string(v) != string(yogaValue(i)):
			t.Fatalf("key %d holds %d bytes that are not its value", i, len(v))
		case !found && n < 0:
			n = i
		}
	}
	if n < 0 {
		n = upTo
	}
	if got := db.Len(); got != int64(n) {
		t.Fatalf("the database holds %d keys, of which %d are the giver's", got, n)
	}
	return n
}

func copyTree(t *testing.T, from string) string {
	t.Helper()
	to := filepath.Join(t.TempDir(), "copy")
	for name, data := range tree(t, from) {
		write(t, filepath.Join(to, name), data)
	}
	return to
}

// A node pre-copies from a member whose YogaDB is written to throughout,
// with no pause. What it holds afterwards is that database at one moment,
// and the moment is the end of the push of its files, not the beginning:
// everything written while they were pushed is there. The member's database
// is out of snapshot mode, and what it wrote in that mode is in it.
func TestPrecopyOfAYogaDBThatIsWrittenTo(t *testing.T) {
	const preload = 6000
	g, c := startNode(t, "giver"), startNode(t, "joiner")
	db := openYoga(t, g.dir)
	batch := db.NewBatch()
	for i := range preload {
		if err := batch.Set(yogaKey(i), yogaValue(i), 0); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := batch.Commit(true); err != nil {
		t.Fatal(err)
	}
	batch.Close()

	// The member takes writes, one key after the other, from before the
	// round until after it.
	var written atomic.Int64
	written.Store(preload)
	stop := make(chan struct{})
	var writer sync.WaitGroup
	writer.Add(1)
	go func() {
		defer writer.Done()
		for i := preload; ; i++ {
			select {
			case <-stop:
				return
			default:
			}
			if _, err := db.Put(yogaKey(i), yogaValue(i), 0); err != nil {
				t.Errorf("a write to a database that is giving a pre-copy: %v", err)
				return
			}
			written.Store(int64(i + 1))
		}
	}()

	var atBegin, beforeEnd, afterEnd int64
	var frozenFiles []string
	err := ServePrecopy(Source{Srv: g.srv, Base: "srv_" + g.id, Names: names, ID: g.id,
		Begin: func(context.Context) (string, []string, error) {
			info, err := db.BeginSnapshot()
			atBegin = written.Load()
			for _, f := range info.Files {
				frozenFiles = append(frozenFiles, f.AbsPath)
			}
			return g.dir, frozenFiles, err
		},
		End: func(_ context.Context, keep func(log []string) error) error {
			beforeEnd = written.Load()
			err := leaveYoga(db, keep)
			afterEnd = written.Load()
			return err
		}})
	if err != nil {
		t.Fatal(err)
	}
	tk := c.taker()
	tk.Replay = replayYoga
	stats, err := tk.Precopy(t.Context(), []Giver{g.giver()}, PrecopyConfig{Rounds: 1})
	if err != nil {
		t.Fatal(err)
	}
	// It reads, as it has all along.
	if v, found, _, _, err := db.Get(yogaKey(preload)); err != nil || !found || string(v) != string(yogaValue(preload)) {
		t.Fatalf("a read of the member's database after the round: found %v, %v", found, err)
	}
	close(stop)
	writer.Wait()
	total := int(written.Load())
	round := stats.Rounds[0]
	t.Logf("round: %d bytes sent in %v; %d files of %d bytes, and a log of %d bytes in %d files",
		round.Sent, round.Took, round.Files, round.Bytes, round.Log, round.Segments)
	t.Logf("%d keys when the snapshot began, %d when it was ended, %d when that was done, %d in the end",
		atBegin, beforeEnd, afterEnd, total)
	if beforeEnd-atBegin < 10 {
		t.Fatalf("only %d keys were written while the files were pushed: the member was not serving, or the test is too small", beforeEnd-atBegin)
	}
	if round.Files != len(frozenFiles) || round.Segments < 1 || round.Log == 0 {
		t.Fatalf("round %+v", round)
	}

	// The pre-copy, opened as a database on a copy of it.
	n := held(t, copyTree(t, precopyBasis(c.dir)), total)
	if int64(n) < beforeEnd || int64(n) > afterEnd+1 {
		t.Fatalf("the pre-copy holds the first %d keys; the member had written %d when it ended the snapshot and %d when that was done", n, beforeEnd, afterEnd)
	}
	// It is the database's files and no more: no lock, no state, no log.
	if got := tree(t, precopyBasis(c.dir)); len(got) != round.Files {
		t.Fatalf("the pre-copy holds %d files; the member froze %d", len(got), round.Files)
	}

	// The member: in no snapshot, nothing of one left in or beside its
	// directory, and everything it was given.
	if _, err := db.EndSnapshot(); !errors.Is(err, yogadb.ErrNoSnapshot) && !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("the member's database after the round: EndSnapshot says %v; want that it is in none", err)
	}
	if left := beside(g.dir); len(left) != 0 {
		t.Fatalf("left beside the member's store: %v", left)
	}
	for _, pattern := range []string{"YOGA-SNAPSHOT-WAL-*", ".yoga-snapshot-*"} {
		if left, _ := filepath.Glob(filepath.Join(g.dir, pattern)); len(left) != 0 {
			t.Fatalf("left in the member's store directory: %v", left)
		}
	}
	// A second snapshot can follow the first.
	if _, err := db.BeginSnapshot(); err != nil {
		t.Fatalf("a snapshot after the round: %v", err)
	}
	if err := leaveYoga(db, RemoveLog); err != nil {
		t.Fatal(err)
	}

	// The node joins. The member's database is closed for that push, as a
	// giver's is in the view change, and the push starts from the pre-copy.
	db.Close()
	size := dirSize(g.dir)
	if err := os.MkdirAll(c.dir, 0700); err != nil {
		t.Fatal(err)
	}
	sent := finalPush(t, g, c)
	t.Logf("the push that admits the node: %d bytes sent, of a %d-byte store, after %d more keys", sent, size, total-n)
	// Without the lock files: each node has its own, and they are not pushed.
	if err := sameTree(dataTree(t, g.dir), dataTree(t, c.dir)); err != nil {
		t.Fatalf("the node's store is not the member's directory: %v", err)
	}
	if got := held(t, c.dir, total+1); got != total {
		t.Fatalf("the node's store holds %d of the member's %d keys", got, total)
	}
	if got := held(t, g.dir, total+1); got != total {
		t.Fatalf("the member's store holds %d of its %d keys", got, total)
	}
}

// A database that is opened in snapshot mode, because the process that put
// it there stopped before it ended it, is taken out of the mode by the same
// call a giver makes, and holds what was written in the mode. Once the log
// has been removed, the call says the database is in no snapshot.
func TestLeavingASnapshotThatAnEarlierProcessLeft(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "store")
	db := openYoga(t, dir)
	for i := range 100 {
		if _, err := db.Put(yogaKey(i), yogaValue(i), 0); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := db.BeginSnapshot(); err != nil {
		t.Fatal(err)
	}
	for i := 100; i < 200; i++ {
		if _, err := db.Put(yogaKey(i), yogaValue(i), 0); err != nil {
			t.Fatal(err)
		}
	}
	db.Close() // the process stops

	db = openYoga(t, dir)
	kept := 0
	if err := leaveYoga(db, func(log []string) error {
		kept = len(log)
		return RemoveLog(log)
	}); err != nil {
		t.Fatal(err)
	}
	if kept == 0 {
		t.Fatal("the database was reopened in no snapshot: the mode did not survive the stop, or was ended by the open")
	}
	// Again, as the next open does: nothing to leave, and that is no error.
	for range 2 {
		if err := leaveYoga(db, func([]string) error { t.Error("a log was handed over twice"); return nil }); err != nil {
			t.Fatalf("leaving a snapshot that has been left: %v", err)
		}
	}
	if left, _ := filepath.Glob(filepath.Join(dir, "YOGA-SNAPSHOT-WAL-*")); len(left) != 0 {
		t.Fatalf("left in the store directory: %v", left)
	}
	db.Close()
	if got := held(t, dir, 300); got != 200 {
		t.Fatalf("the database holds %d keys; 100 were written before the snapshot and 100 in it", got)
	}
	// A database that was never in one.
	fresh := openYoga(t, filepath.Join(t.TempDir(), "fresh"))
	defer fresh.Close()
	if err := leaveYoga(fresh, func([]string) error { t.Error("a log from no snapshot"); return nil }); err != nil {
		t.Fatalf("leaving no snapshot: %v", err)
	}
}
