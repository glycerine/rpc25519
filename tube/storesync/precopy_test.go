package storesync

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	rpc "github.com/glycerine/rpc25519"
)

// rewrite changes a file where it is, as a database does: same name, same
// inode, new bytes.
func rewrite(t *testing.T, path string, at int64, data string) {
	t.Helper()
	f, err := os.OpenFile(path, os.O_WRONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.WriteAt([]byte(data), at); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
}

// tree reads every file under dir, by path relative to dir.
func tree(t *testing.T, dir string) map[string]string {
	t.Helper()
	got := map[string]string{}
	err := filepath.WalkDir(dir, func(path string, d os.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return err
		}
		rel, err := filepath.Rel(dir, path)
		if err != nil {
			return err
		}
		b, err := os.ReadFile(path)
		got[rel] = string(b)
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	return got
}

func sameTree(a, b map[string]string) error {
	for name, data := range a {
		other, ok := b[name]
		if !ok {
			return fmt.Errorf("%s is missing", name)
		}
		if other != data {
			return fmt.Errorf("%s differs (%d bytes against %d)", name, len(data), len(other))
		}
	}
	for name := range b {
		if _, ok := a[name]; !ok {
			return fmt.Errorf("%s is extra", name)
		}
	}
	return nil
}

// beside lists what lies beside the store at dir.
func beside(dir string) []string {
	left, _ := filepath.Glob(dir + ".*")
	return left
}

// Why a giver's files have to stand still for a push, and why a node does
// not replay a log through a staging directory's names. Staging gives each
// file a second name, which is all jsync needs to compare against. On Linux
// that is a hard link, and a file rewritten in place changes under both
// names.
func TestStagingLinkIsNotACopy(t *testing.T) {
	if runtime.GOOS == "darwin" {
		t.Skip("staging clones on macOS")
	}
	dir := filepath.Join(t.TempDir(), "store")
	write(t, filepath.Join(dir, "a.db"), "original bytes")
	staging, err := Stage(dir)
	if err != nil {
		t.Fatal(err)
	}
	rewrite(t, filepath.Join(dir, "a.db"), 0, "REWRITTEN")
	if got := read(t, filepath.Join(staging, "a.db")); got != "REWRITTENbytes" {
		t.Fatalf("the staged name reads %q; a hard link was expected to follow the store", got)
	}
}

// precopyFor puts a pre-copy holding files, given by giver, beside dir.
func precopyFor(t *testing.T, dir, giver string, files map[string]string) {
	t.Helper()
	root := dir + precopyMark
	for name, data := range files {
		write(t, filepath.Join(root, precopyFiles, name), data)
	}
	write(t, filepath.Join(root, precopyFrom), giver)
}

// The push that gives a joining node its store starts from the pre-copy, if
// the node made one, and not from the store it had. The pre-copy has served
// once that store is committed.
func TestStageStartsFromThePrecopy(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "store")
	write(t, filepath.Join(dir, "a.db"), "stale a")
	write(t, filepath.Join(dir, "only-in-store.db"), "x")
	if PrecopyGiver(dir) != "" {
		t.Fatal("a giver is named without a pre-copy")
	}
	pre := map[string]string{"a.db": "pre-copied a", "sub/b.db": "pre-copied b"}
	precopyFor(t, dir, "member-7\n", pre)
	if got := PrecopyGiver(dir); got != "member-7" {
		t.Fatalf("pre-copy giver %q", got)
	}

	staging, err := Stage(dir)
	if err != nil {
		t.Fatal(err)
	}
	if err := sameTree(pre, tree(t, staging)); err != nil {
		t.Fatalf("the staging directory does not start as the pre-copy: %v", err)
	}
	// What a push does: new files renamed into place.
	write(t, filepath.Join(staging, "a.db.new"), "giver's a")
	if err := os.Rename(filepath.Join(staging, "a.db.new"), filepath.Join(staging, "a.db")); err != nil {
		t.Fatal(err)
	}
	if read(t, filepath.Join(dir, "a.db")) != "stale a" || read(t, filepath.Join(dir+precopyMark, precopyFiles, "a.db")) != "pre-copied a" {
		t.Fatal("a push into the staging directory changed the store or the pre-copy")
	}

	// A push that is given up leaves the pre-copy for the next giver.
	Discard(staging)
	if PrecopyGiver(dir) != "member-7" {
		t.Fatal("discarding a staging directory removed the pre-copy")
	}

	staging, err = Stage(dir)
	if err != nil {
		t.Fatal(err)
	}
	if err := Commit(dir, staging); err != nil {
		t.Fatal(err)
	}
	if err := sameTree(pre, tree(t, dir)); err != nil {
		t.Fatalf("the committed store: %v", err)
	}
	if left := beside(dir); len(left) != 0 {
		t.Fatalf("left beside the store after Commit: %v", left)
	}
}

// Clean runs before a store is opened. The node made its pre-copy just
// before that, to join with, so Clean must leave it.
func TestCleanKeepsThePrecopy(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "store")
	write(t, filepath.Join(dir, "a.db"), "a")
	precopyFor(t, dir, "g", map[string]string{"a.db": "pre"})
	// A pre-copy round that was interrupted, and the scratch directory of a
	// pre-copy this node was giving: names for its frozen files, and a log.
	write(t, filepath.Join(dir+stagingMark+"x", "a.db"), "half")
	scratch := dir + snapshotMark + "y"
	if err := os.MkdirAll(filepath.Join(scratch, viewDir), 0700); err != nil {
		t.Fatal(err)
	}
	if err := stageFile(filepath.Join(dir, "a.db"), filepath.Join(scratch, viewDir, "a.db")); err != nil {
		t.Fatal(err)
	}
	write(t, filepath.Join(scratch, logDir, logName(0)), "log")
	if err := Clean(dir); err != nil {
		t.Fatal(err)
	}
	left := beside(dir)
	if len(left) != 1 || left[0] != dir+precopyMark || PrecopyGiver(dir) != "g" {
		t.Fatalf("beside the store after Clean: %v", left)
	}
	if read(t, filepath.Join(dir, "a.db")) != "a" {
		t.Fatal("removing a second name for a store file changed the file")
	}
	if err := DropPrecopy(dir); err != nil {
		t.Fatal(err)
	}
	if left := beside(dir); len(left) != 0 {
		t.Fatalf("beside the store after DropPrecopy: %v", left)
	}
	if err := DropPrecopy(dir); err != nil {
		t.Fatalf("dropping a pre-copy that is not there: %v", err)
	}
}

// The tests below run the pre-copy protocol between rpc25519 servers on a
// real network, through the jsync API. Most use a stand-in for the database
// (fakeDB), which makes what is written while a round runs exact.
// TestPrecopyOfAYogaDBThatIsWrittenTo runs it with YogaDB, and Hermes and
// ZeusDB test it with their stores.

// change is one write to a database file: Data at offset At, or appended if
// At is negative. An append done twice is not the append done once, so a
// copy that was taken after a change and has the change replayed on it
// shows.
type change struct {
	File string
	At   int64
	Data []byte
}

func (c change) apply(dir string) error {
	flag := os.O_WRONLY
	if c.At < 0 {
		flag |= os.O_APPEND
	}
	f, err := os.OpenFile(filepath.Join(dir, c.File), flag, 0)
	if err != nil {
		return err
	}
	if c.At < 0 {
		_, err = f.Write(c.Data)
	} else {
		_, err = f.WriteAt(c.Data, c.At)
	}
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	return err
}

// fakeState is what the stand-in notes beside a database's files, as YogaDB
// notes the mode a database is in. It is not one of the database's files.
const fakeState = "FAKE.STATE"

// fakeDB stands in for a member's YogaDB as far as storesync knows one: a
// directory of files (here *.db) that can be put into a snapshot mode. In
// that mode a change is logged and the files stand still. Leaving it applies
// the log to the files where they are, and hands the log over as files in a
// directory inside the database's own, two changes to a file.
type fakeDB struct {
	t   *testing.T
	dir string

	mu     sync.Mutex
	frozen bool
	log    []change
	begun  int
	ended  int
	// onBegin runs once the k-th snapshot has begun. It stands for what
	// reaches a serving member while it pushes its files.
	onBegin func(k int)
	// beginErr and endErr make the member refuse, and be unable to leave
	// snapshot mode.
	beginErr, endErr error
}

func (n *node) database(t *testing.T) *fakeDB {
	return &fakeDB{t: t, dir: n.dir}
}

func (db *fakeDB) change(file string, at int64, data string) {
	db.mu.Lock()
	defer db.mu.Unlock()
	c := change{File: file, At: at, Data: []byte(data)}
	if db.frozen {
		db.log = append(db.log, c)
	} else if err := c.apply(db.dir); err != nil {
		db.t.Error(err)
	}
}

func (db *fakeDB) counts() (begun, ended int, frozen bool) {
	db.mu.Lock()
	defer db.mu.Unlock()
	return db.begun, db.ended, db.frozen
}

func (db *fakeDB) begin(ctx context.Context) (string, []string, error) {
	db.mu.Lock()
	if db.beginErr != nil {
		defer db.mu.Unlock()
		return "", nil, db.beginErr
	}
	left := db.frozen
	db.mu.Unlock()
	if left {
		// As Hermes and ZeusDB do: a snapshot that an earlier round could
		// not end is ended first.
		if err := db.end(ctx, RemoveLog); err != nil {
			return "", nil, err
		}
	}
	db.mu.Lock()
	db.frozen = true
	db.begun++
	k, hook := db.begun, db.onBegin
	db.mu.Unlock()
	files, err := filepath.Glob(filepath.Join(db.dir, "*.db"))
	if err != nil {
		return "", nil, err
	}
	if hook != nil {
		hook(k)
	}
	return db.dir, files, nil
}

func (db *fakeDB) end(ctx context.Context, keep func(log []string) error) error {
	db.mu.Lock()
	defer db.mu.Unlock()
	if db.endErr != nil {
		return db.endErr
	}
	if !db.frozen {
		return errors.New("the database is in no snapshot")
	}
	export := filepath.Join(db.dir, fmt.Sprintf("export-%d", db.begun))
	if err := os.Mkdir(export, 0700); err != nil {
		return err
	}
	var paths []string
	for at := 0; at == 0 || at < len(db.log); at += 2 {
		b, err := json.Marshal(db.log[at:min(at+2, len(db.log))])
		if err != nil {
			return err
		}
		// The names sort the other way round than the files are to be
		// replayed: the order is that of the slice.
		p := filepath.Join(export, fmt.Sprintf("part-%04d", 9999-at))
		if err := os.WriteFile(p, b, 0600); err != nil {
			return err
		}
		paths = append(paths, p)
	}
	for _, c := range db.log {
		if err := c.apply(db.dir); err != nil {
			return err
		}
	}
	db.log, db.frozen = nil, false
	db.ended++
	err := keep(paths)
	os.Remove(export)
	return err
}

// replayFake is a node's side of fakeDB: it applies a log to a copy of the
// frozen files, where they are. Like YogaDB it refuses a directory that
// holds the state of some other snapshot, and leaves its own beside the
// files.
func replayFake(dir string, log []string) error {
	state := filepath.Join(dir, fakeState)
	if _, err := os.Stat(state); err == nil {
		return errors.New("the directory holds the state of another snapshot")
	}
	if err := os.WriteFile(state, []byte("replaying"), 0600); err != nil {
		return err
	}
	for _, p := range log {
		b, err := os.ReadFile(p)
		if err != nil {
			return err
		}
		var part []change
		if err := json.Unmarshal(b, &part); err != nil {
			return fmt.Errorf("%s: %w", filepath.Base(p), err)
		}
		for _, c := range part {
			if err := c.apply(dir); err != nil {
				return err
			}
		}
	}
	return os.WriteFile(state, []byte("applied"), 0600)
}

var names = Names{Sync: "test-jsync-", Precopy: "test-precopy-"}

type node struct {
	id   string
	srv  *rpc.Server
	addr string
	dir  string // the store directory
}

func startNode(t *testing.T, id string) *node {
	t.Helper()
	cfg := rpc.NewConfig()
	cfg.TCPonly_no_TLS = true
	cfg.ServerAddr = "127.0.0.1:0"
	srv := rpc.NewServer("srv_"+id, cfg)
	addr, err := srv.Start()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { srv.Close() })
	return &node{id: id, srv: srv, addr: addr.Network() + "://" + addr.String(), dir: filepath.Join(t.TempDir(), "store")}
}

func (n *node) giver() Giver { return Giver{ID: n.id, Addr: n.addr} }

func (n *node) taker() Taker {
	return Taker{Srv: n.srv, Base: "srv_" + n.id, Names: names, ID: n.id, Addr: n.addr, Dir: n.dir, Replay: replayFake}
}

// serve makes n a giver of db.
func (n *node) serve(t *testing.T, db *fakeDB) *fakeDB {
	t.Helper()
	if db == nil {
		db = n.database(t)
	}
	err := ServePrecopy(Source{Srv: n.srv, Base: "srv_" + n.id, Names: names, ID: n.id, Begin: db.begin, End: db.end})
	if err != nil {
		t.Fatal(err)
	}
	return db
}

// fill writes files of pseudo-random bytes, which jsync cannot compress or
// find twice, so that the bytes a push sends say what it had to send.
func fill(t *testing.T, dir string, files, size int, seed uint64) {
	t.Helper()
	r := rand.New(rand.NewPCG(seed, seed))
	for i := range files {
		b := make([]byte, size)
		for j := range b {
			b[j] = byte(r.Uint32())
		}
		write(t, filepath.Join(dir, fmt.Sprintf("file-%d.db", i)), string(b))
	}
}

func noise(n int, seed uint64) string {
	r := rand.New(rand.NewPCG(seed, 99))
	b := make([]byte, n)
	for j := range b {
		b[j] = byte(r.Uint32())
	}
	return string(b)
}

// finalPush is what the view change that admits the node does: the giver
// pushes its directory, which nothing writes to for as long as that takes,
// into a staging directory of the taker's store, and the taker commits it.
func finalPush(t *testing.T, giver, taker *node) int64 {
	t.Helper()
	var gate Gate
	service := names.Sync + "final-" + rpc.NewCallID("")
	if err := Listen(taker.srv, service, &gate); err != nil {
		t.Fatal(err)
	}
	staging, err := Stage(taker.dir)
	if err != nil {
		t.Fatal(err)
	}
	gate.Expect(names.Sync + giver.id)
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	sent, err := PushStore(ctx, giver.srv, "srv_"+giver.id, names.Sync+giver.id, service, taker.addr, giver.dir, staging)
	gate.Expect("")
	if err != nil {
		t.Fatal(err)
	}
	if err := Commit(taker.dir, staging); err != nil {
		t.Fatal(err)
	}
	return sent
}

// A node pre-copies from a member that is written to while it pushes its
// files. What the node holds afterwards is the member's database as it was
// when the push ended: the frozen files, with the log of what was written
// meanwhile replayed on them. A second round finds little to send and a
// member that logged nothing, and that settles it. The view change then has
// little left to send.
func TestPrecopyHoldsTheGiverAsOfTheEndOfThePush(t *testing.T) {
	const files, size = 4, 512 << 10
	g, c := startNode(t, "giver"), startNode(t, "joiner")
	fill(t, g.dir, files, size, 1)
	db := g.database(t)
	// While the files of the first round are pushed, 64 KiB of one file are
	// rewritten and another grows five times. During the second round
	// nothing is written.
	var frozenImage map[string]string
	db.onBegin = func(k int) {
		if k != 1 {
			return
		}
		frozenImage = tree(t, g.dir)
		db.change("file-2.db", 100<<10, noise(64<<10, 7))
		for i := range 5 {
			db.change("file-1.db", -1, noise(1<<10, uint64(20+i)))
		}
		if err := sameTree(frozenImage, tree(t, g.dir)); err != nil {
			t.Errorf("a file of a database in snapshot mode changed: %v", err)
		}
	}
	g.serve(t, db)

	stats, err := c.taker().Precopy(t.Context(), []Giver{g.giver()}, PrecopyConfig{Settle: 16 << 10})
	if err != nil {
		t.Fatal(err)
	}
	for i, r := range stats.Rounds {
		t.Logf("round %d: %d bytes sent in %v; %d files of %d bytes, and a log of %d bytes in %d files",
			i+1, r.Sent, r.Took, r.Files, r.Bytes, r.Log, r.Segments)
	}
	begun, ended, frozen := db.counts()
	if len(stats.Rounds) != 2 || begun != 2 || ended != 2 || frozen {
		t.Fatalf("%d rounds; the database began %d snapshots and ended %d, in snapshot mode now: %v; want two rounds, each begun and ended",
			len(stats.Rounds), begun, ended, frozen)
	}
	whole := int64(files * size)
	first, second := stats.Rounds[0], stats.Rounds[1]
	if first.Sent < whole || first.Files != files || first.Bytes != whole || first.From != g.id {
		t.Fatalf("first round %+v; want the whole %d-byte store from %s", first, whole, g.id)
	}
	// Six changes, two to a file of log.
	if first.Segments != 3 || first.Log < 64<<10+5<<10 {
		t.Fatalf("first round's log: %d bytes in %d files; 69 KiB were written in six changes", first.Log, first.Segments)
	}
	// The node replayed that log, so the second round's push finds the
	// files it compares against: it sends less than half of the 69 KiB that
	// were written. Even a log of nothing is one file.
	if second.Sent > 32<<10 || second.Segments != 1 || second.Log > 16<<10 || second.Bytes != whole+5<<10 {
		t.Fatalf("second round %+v; nothing had been written since the first", second)
	}
	if stats.Sent() != first.Sent+second.Sent {
		t.Fatalf("total %d", stats.Sent())
	}

	// The pre-copy is the giver's database, files and nothing else, beside a
	// store that the node does not have yet. The giver is in no snapshot,
	// with nothing left in or beside its directory.
	if got := PrecopyGiver(c.dir); got != g.id {
		t.Fatalf("pre-copy giver %q; want %q", got, g.id)
	}
	now := tree(t, g.dir)
	if len(now) != files || sameTree(frozenImage, now) == nil {
		t.Fatalf("the giver's directory holds %d files; want its %d, changed by what it logged", len(now), files)
	}
	if err := sameTree(now, tree(t, precopyBasis(c.dir))); err != nil {
		t.Fatalf("the pre-copy is not the giver's database: %v", err)
	}
	if _, err := os.Stat(c.dir); err == nil {
		t.Fatal("a pre-copy created the store")
	}
	if left := beside(g.dir); len(left) != 0 {
		t.Fatalf("left beside the giver's store: %v", left)
	}
	if left := beside(c.dir); len(left) != 1 {
		t.Fatalf("beside the joiner's store: %v; want the pre-copy alone", left)
	}

	// The node joins. Its store is empty; the giver has taken 32 KiB more.
	db.change("file-0.db", 200<<10, noise(32<<10, 8))
	if err := os.MkdirAll(c.dir, 0700); err != nil {
		t.Fatal(err)
	}
	sent := finalPush(t, g, c)
	t.Logf("the push that admits the node: %d bytes sent, of a %d-byte store", sent, whole)
	if sent > whole/4 {
		t.Fatalf("the push that admits the node sent %d bytes of a %d-byte store that it had pre-copied", sent, whole)
	}
	if err := sameTree(tree(t, g.dir), tree(t, c.dir)); err != nil {
		t.Fatalf("the joiner's store is not the giver's: %v", err)
	}
	if left := beside(c.dir); len(left) != 0 {
		t.Fatalf("left beside the joiner's store: %v", left)
	}
}

// Without a pre-copy the same push sends the store. This is the cost that
// the pre-copy moves out of the view change.
func TestJoinWithoutPrecopySendsTheStore(t *testing.T) {
	const files, size = 4, 512 << 10
	g, c := startNode(t, "giver"), startNode(t, "joiner")
	fill(t, g.dir, files, size, 1)
	if err := os.MkdirAll(c.dir, 0700); err != nil {
		t.Fatal(err)
	}
	if sent := finalPush(t, g, c); sent < files*size {
		t.Fatalf("a push into an empty store sent %d bytes of %d", sent, files*size)
	}
}

// A node goes on pre-copying while its giver logs much during a round, up
// to the number of rounds it is configured for, and stops after the first
// round during which the giver logged little: it is then as close as it
// gets.
func TestRoundsGoOnWhileTheGiverLogsMuch(t *testing.T) {
	for _, tc := range []struct {
		name  string
		cfg   PrecopyConfig
		quiet int // the first round during which nothing is written
		want  int
	}{
		{"a giver that is not written to", PrecopyConfig{Settle: 1 << 10}, 1, 1},
		{"a giver that is always written to", PrecopyConfig{Settle: 1 << 10}, 99, 3},
		{"two rounds asked for", PrecopyConfig{Rounds: 2, Settle: 1 << 10}, 99, 2},
		{"one round asked for", PrecopyConfig{Rounds: 1, Settle: 1 << 10}, 99, 1},
		{"a giver that falls quiet in the fourth of five", PrecopyConfig{Rounds: 5, Settle: 1 << 10}, 4, 4},
		{"a log that is under the default of 16 MiB", PrecopyConfig{}, 99, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			g, c := startNode(t, "giver"), startNode(t, "joiner")
			fill(t, g.dir, 2, 128<<10, 81)
			db := g.database(t)
			db.onBegin = func(k int) {
				if k < tc.quiet {
					db.change("file-0.db", 0, noise(32<<10, uint64(90+k)))
				}
			}
			g.serve(t, db)
			stats, err := c.taker().Precopy(t.Context(), []Giver{g.giver()}, tc.cfg)
			if err != nil {
				t.Fatal(err)
			}
			begun, ended, frozen := db.counts()
			if len(stats.Rounds) != tc.want || begun != tc.want || ended != tc.want || frozen {
				t.Fatalf("%d rounds, %d snapshots begun and %d ended; want %d", len(stats.Rounds), begun, ended, tc.want)
			}
			if err := sameTree(tree(t, g.dir), tree(t, precopyBasis(c.dir))); err != nil {
				t.Fatalf("after %d rounds the pre-copy is not the giver's database: %v", tc.want, err)
			}
		})
	}
}

// Nothing that a pre-copy holds can reach the store unless the giver holds
// it too. Here the pre-copy is damaged in every way a copy can be: a file
// rewritten in part, one cut short, one grown, one removed, one that the
// giver never had. The store that the view change commits is the giver's
// directory, byte for byte.
func TestDamagedPrecopyCannotReachTheStore(t *testing.T) {
	const files, size = 5, 256 << 10
	g, c := startNode(t, "giver"), startNode(t, "joiner")
	fill(t, g.dir, files, size, 3)
	g.serve(t, nil)
	if _, err := c.taker().Precopy(t.Context(), []Giver{g.giver()}, PrecopyConfig{Rounds: 1}); err != nil {
		t.Fatal(err)
	}
	pre := precopyBasis(c.dir)
	rewrite(t, filepath.Join(pre, "file-0.db"), 1000, noise(50<<10, 11))
	if err := os.Truncate(filepath.Join(pre, "file-1.db"), size/3); err != nil {
		t.Fatal(err)
	}
	f, err := os.OpenFile(filepath.Join(pre, "file-2.db"), os.O_WRONLY|os.O_APPEND, 0)
	if err != nil {
		t.Fatal(err)
	}
	f.WriteString(noise(40<<10, 12))
	f.Close()
	if err := os.Remove(filepath.Join(pre, "file-3.db")); err != nil {
		t.Fatal(err)
	}
	write(t, filepath.Join(pre, "never-the-givers.db"), noise(10<<10, 13))
	// And the state of a replay that was never finished.
	write(t, filepath.Join(pre, fakeState), "replaying")

	if err := os.MkdirAll(c.dir, 0700); err != nil {
		t.Fatal(err)
	}
	sent := finalPush(t, g, c)
	if err := sameTree(tree(t, g.dir), tree(t, c.dir)); err != nil {
		t.Fatalf("the store committed from a damaged pre-copy is not the giver's directory: %v", err)
	}
	// It still served for what was whole: one file of five was intact, and
	// most of the others' chunks.
	if sent >= files*size {
		t.Fatalf("%d bytes sent; a damaged pre-copy was of no use at all", sent)
	}
	t.Logf("repairing the damaged pre-copy sent %d bytes of a %d-byte store", sent, files*size)
}

// A round that fails, wherever it fails, leaves the pre-copy of the round
// before, nothing else beside the store, and nothing beside the giver's. The
// giver's database is out of snapshot mode again, unless leaving it is what
// failed; then the next round ends it first.
func TestFailedRoundKeepsTheEarlierPrecopy(t *testing.T) {
	refusal := errors.New("the member is in the middle of a view change")
	full := errors.New("no space left on device")
	for _, tc := range []struct {
		name  string
		fail  func(db *fakeDB, tk *Taker)
		mend  func(db *fakeDB)
		want  string
		stuck bool // the giver's database stays in snapshot mode
	}{
		{name: "the member refuses", want: refusal.Error(),
			fail: func(db *fakeDB, tk *Taker) { db.beginErr = refusal },
			mend: func(db *fakeDB) { db.beginErr = nil }},
		{name: "the member cannot leave snapshot mode", want: full.Error(), stuck: true,
			fail: func(db *fakeDB, tk *Taker) { db.endErr = full },
			mend: func(db *fakeDB) { db.endErr = nil }},
		// The first file of the log is applied, where the files are, before
		// the second turns out not to be one.
		{name: "the log does not replay", want: "replaying the giver's log",
			fail: func(db *fakeDB, tk *Taker) {
				tk.Replay = func(dir string, log []string) error {
					if err := os.WriteFile(log[len(log)-1], []byte("torn"), 0600); err != nil {
						return err
					}
					return replayFake(dir, log)
				}
			}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			g, c := startNode(t, "giver"), startNode(t, "joiner")
			fill(t, g.dir, 3, 128<<10, 5)
			db := g.serve(t, nil)
			// One taker for all attempts: a node registers its jsync side once.
			var gate Gate
			tk := c.taker()
			if err := Listen(c.srv, names.Sync+c.id, &gate); err != nil {
				t.Fatal(err)
			}
			if _, err := tk.round(t.Context(), &gate, c.dir, g.giver()); err != nil {
				t.Fatal(err)
			}
			was := tree(t, precopyBasis(c.dir))

			// The giver changes one file. While it pushes, it logs changes to
			// the two others, which the push therefore finds as the node has
			// them: the node's staging directory keeps its second names for
			// those, and the log is replayed on exactly them.
			db.change("file-0.db", 0, noise(8<<10, 6))
			db.mu.Lock()
			db.onBegin = func(int) {
				db.change("file-1.db", 0, noise(4<<10, 7))
				db.change("file-1.db", -1, noise(4<<10, 8))
				db.change("file-2.db", 64<<10, noise(4<<10, 9))
			}
			failing := tk
			tc.fail(db, &failing)
			db.mu.Unlock()
			if _, err := failing.round(t.Context(), &gate, c.dir, g.giver()); err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("round: %v; want an error that says %q", err, tc.want)
			}
			if err := sameTree(was, tree(t, precopyBasis(c.dir))); err != nil {
				t.Fatalf("a failed round changed the pre-copy: %v", err)
			}
			if left := beside(c.dir); len(left) != 1 || left[0] != c.dir+precopyMark {
				t.Fatalf("beside the store after a failed round: %v", left)
			}
			if left := beside(g.dir); len(left) != 0 {
				t.Fatalf("left beside the giver's store: %v", left)
			}
			begun, ended, frozen := db.counts()
			if frozen != tc.stuck || !tc.stuck && begun != ended {
				t.Fatalf("the giver's database began %d snapshots and ended %d, in snapshot mode now: %v", begun, ended, frozen)
			}
			if got := tree(t, g.dir); len(got) != 3 {
				t.Fatalf("the giver's directory holds %d files; want its three and no log", len(got))
			}

			// Once what failed is mended, the next round carries on from the
			// pre-copy that was kept.
			db.mu.Lock()
			if tc.mend != nil {
				tc.mend(db)
			}
			db.onBegin = nil
			db.mu.Unlock()
			if _, err := tk.round(t.Context(), &gate, c.dir, g.giver()); err != nil {
				t.Fatalf("the round after the failed one: %v", err)
			}
			if _, _, frozen := db.counts(); frozen {
				t.Fatal("the giver's database is still in snapshot mode")
			}
			if err := sameTree(tree(t, g.dir), tree(t, precopyBasis(c.dir))); err != nil {
				t.Fatalf("the pre-copy after the next round: %v", err)
			}
		})
	}
}

// answerWith makes n a member that answers every pre-copy request with what
// answer returns, and pushes nothing. answer may put files where a push
// would have: the nodes of these tests share a disk.
func (n *node) answerWith(t *testing.T, answer func(q precopyAsk) precopyAnswer) {
	t.Helper()
	err := n.srv.RegisterPeerServiceFunc(names.Precopy+n.id, func(myPeer *rpc.LocalPeer, ctx context.Context, incoming <-chan *rpc.Circuit) error {
		for {
			select {
			case c := <-incoming:
				if c == nil {
					return nil
				}
				go func() {
					defer c.Close(nil)
					for {
						select {
						case f := <-c.Reads:
							if f == nil {
								return
							}
							if f.FragOp != askOp {
								continue
							}
							var q precopyAsk
							if json.Unmarshal(f.Payload, &q) != nil {
								return
							}
							b, err := json.Marshal(answer(q))
							if err != nil {
								return
							}
							out := c.LpbFrom.NewFragment()
							out.FragOp, out.FragSubject, out.Payload = answerOp, f.FragSubject, b
							c.SendOneWay(out, time.Second, 0)
						case <-c.Halt.ReqStop.Chan:
							return
						case <-ctx.Done():
							return
						}
					}
				}()
			case <-ctx.Done():
				return ctx.Err()
			case <-myPeer.Halt.ReqStop.Chan:
				return nil
			}
		}
	})
	if err != nil {
		t.Fatal(err)
	}
}

// A node takes nothing a giver says on trust. The answer names the files
// that were pushed and counts the files of log; the node opens a database
// only on a directory that holds exactly those files, with a log of which
// every file is there.
func TestNodeChecksWhatAGiverSaysItPushed(t *testing.T) {
	entry := func(file, data string) string {
		b, _ := json.Marshal([]change{{File: file, At: -1, Data: []byte(data)}})
		return string(b)
	}
	for _, tc := range []struct {
		name   string
		answer func(q precopyAsk) precopyAnswer
		want   string // "" for a round that is good
	}{
		{name: "files and a log that are all there",
			answer: func(q precopyAsk) precopyAnswer {
				write(t, filepath.Join(q.Dir, "a.db"), "a")
				write(t, filepath.Join(q.LogDir, logName(0)), entry("a.db", "+0"))
				write(t, filepath.Join(q.LogDir, logName(1)), entry("a.db", "+1"))
				return precopyAnswer{Files: []string{"a.db"}, Bytes: 1, Segments: 2}
			}},
		{name: "a log of which the last file is missing", want: "file 2 of 2 of the giver's log did not arrive",
			answer: func(q precopyAsk) precopyAnswer {
				write(t, filepath.Join(q.Dir, "a.db"), "a")
				write(t, filepath.Join(q.LogDir, logName(0)), entry("a.db", "+0"))
				return precopyAnswer{Files: []string{"a.db"}, Segments: 2}
			}},
		{name: "a log of which the first file is a directory", want: "file 1 of 1",
			answer: func(q precopyAsk) precopyAnswer {
				write(t, filepath.Join(q.Dir, "a.db"), "a")
				write(t, filepath.Join(q.LogDir, logName(0), "x"), "")
				return precopyAnswer{Files: []string{"a.db"}, Segments: 1}
			}},
		{name: "no log", want: "a log of 0 files",
			answer: func(q precopyAsk) precopyAnswer {
				write(t, filepath.Join(q.Dir, "a.db"), "a")
				return precopyAnswer{Files: []string{"a.db"}}
			}},
		{name: "a log of more files than there can be", want: "a log of",
			answer: func(q precopyAsk) precopyAnswer {
				write(t, filepath.Join(q.Dir, "a.db"), "a")
				return precopyAnswer{Files: []string{"a.db"}, Segments: maxSegments + 1}
			}},
		{name: "a file that was not pushed", want: "holds 1 of the 2 files",
			answer: func(q precopyAsk) precopyAnswer {
				write(t, filepath.Join(q.Dir, "a.db"), "a")
				write(t, filepath.Join(q.LogDir, logName(0)), entry("a.db", "+0"))
				return precopyAnswer{Files: []string{"a.db", "b.db"}, Segments: 1}
			}},
		{name: "a file outside the directory", want: "holds 1 of the 2 files",
			answer: func(q precopyAsk) precopyAnswer {
				write(t, filepath.Join(q.Dir, "a.db"), "a")
				write(t, filepath.Join(filepath.Dir(q.Dir), "outside.db"), "o")
				write(t, filepath.Join(q.LogDir, logName(0)), entry("a.db", "+0"))
				return precopyAnswer{Files: []string{"a.db", filepath.Join("..", "outside.db")}, Segments: 1}
			}},
		{name: "no files", want: "holds 0 of the 0 files",
			answer: func(q precopyAsk) precopyAnswer {
				write(t, filepath.Join(q.LogDir, logName(0)), entry("a.db", "+0"))
				return precopyAnswer{Segments: 1}
			}},
		{name: "an error, with everything in place", want: "its database did not leave snapshot mode",
			answer: func(q precopyAsk) precopyAnswer {
				write(t, filepath.Join(q.Dir, "a.db"), "a")
				write(t, filepath.Join(q.LogDir, logName(0)), entry("a.db", "+0"))
				return precopyAnswer{Err: "its database did not leave snapshot mode", Files: []string{"a.db"}, Segments: 1}
			}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			g, c := startNode(t, "giver"), startNode(t, "joiner")
			g.answerWith(t, tc.answer)
			tk := c.taker()
			replayed := 0
			tk.Replay = func(dir string, log []string) error {
				replayed++
				// Beside the files, as a database leaves its state.
				write(t, filepath.Join(dir, "snapshot-9", "root"), "x")
				return replayFake(dir, log)
			}
			stats, err := tk.Precopy(t.Context(), []Giver{g.giver()}, PrecopyConfig{Rounds: 1})
			if tc.want == "" {
				if err != nil || replayed != 1 {
					t.Fatalf("pre-copy: %v, replayed %d times", err, replayed)
				}
				// Both files of the log, in order, and nothing kept but the
				// database's file.
				if err := sameTree(map[string]string{"a.db": "a+0+1"}, tree(t, precopyBasis(c.dir))); err != nil {
					t.Fatalf("the pre-copy: %v", err)
				}
				if left := beside(c.dir); len(left) != 1 || stats.Rounds[0].Segments != 2 || stats.Rounds[0].Files != 1 {
					t.Fatalf("beside the store: %v; round %+v", left, stats.Rounds[0])
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("pre-copy: %v; want an error that says %q", err, tc.want)
			}
			if replayed != 0 {
				t.Fatal("a database was opened on what the giver pushed")
			}
			if left := beside(c.dir); len(left) != 0 {
				t.Fatalf("left beside the store: %v", left)
			}
			if _, err := os.Stat(filepath.Join(filepath.Dir(c.dir), "outside.db")); tc.name == "a file outside the directory" && err != nil {
				t.Fatalf("a file outside the staging directory was touched: %v", err)
			}
		})
	}
}

// A member gives one pre-copy at a time: each has it read its whole store.
// A node that finds it busy asks the next.
func TestBusyGiverIsPassedOver(t *testing.T) {
	a, b := startNode(t, "a"), startNode(t, "b")
	first, second := startNode(t, "first"), startNode(t, "second")
	fill(t, a.dir, 2, 64<<10, 21)
	fill(t, b.dir, 2, 64<<10, 22)
	entered, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	adb := a.database(t)
	adb.onBegin = func(int) {
		once.Do(func() { close(entered) })
		<-release
	}
	a.serve(t, adb)
	b.serve(t, nil)

	done := make(chan error, 1)
	go func() {
		_, err := first.taker().Precopy(t.Context(), []Giver{a.giver()}, PrecopyConfig{Rounds: 1})
		done <- err
	}()
	<-entered
	// a is busy with first. second asks a, then b.
	stats, err := second.taker().Precopy(t.Context(), []Giver{a.giver(), b.giver()}, PrecopyConfig{Rounds: 1})
	if err != nil {
		t.Fatal(err)
	}
	if len(stats.Rounds) != 1 || stats.Rounds[0].From != b.id || PrecopyGiver(second.dir) != b.id {
		t.Fatalf("pre-copied from %+v; want %s, as %s was busy", stats.Rounds, b.id, a.id)
	}
	if err := sameTree(tree(t, b.dir), tree(t, precopyBasis(second.dir))); err != nil {
		t.Fatal(err)
	}
	// With nobody else to ask, a busy member is an error that says so.
	third := startNode(t, "third")
	if _, err := third.taker().Precopy(t.Context(), []Giver{a.giver()}, PrecopyConfig{Rounds: 1}); err == nil || !strings.Contains(err.Error(), errBusy) {
		t.Fatalf("pre-copy from a busy member alone: %v", err)
	}
	if left := beside(third.dir); len(left) != 0 {
		t.Fatalf("left beside the store of a node that was given nothing: %v", left)
	}
	if begun, _, _ := adb.counts(); begun != 1 {
		t.Fatalf("a busy member began %d snapshots; want the one it is busy with", begun)
	}
	close(release)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if PrecopyGiver(first.dir) != a.id {
		t.Fatal("the first node was not given its pre-copy")
	}
}

// Rounds stay with the member that gave the first: two members hold the same
// records in files that differ, so another's directory is a poor
// continuation. A node that pre-copies again later goes back to its giver.
func TestRoundsStayWithOneGiver(t *testing.T) {
	a, b, c := startNode(t, "a"), startNode(t, "b"), startNode(t, "joiner")
	fill(t, a.dir, 2, 128<<10, 31)
	fill(t, b.dir, 2, 128<<10, 32) // the same records, in different bytes
	adb := a.serve(t, nil)
	bdb := b.database(t)
	bdb.onBegin = func(k int) {
		bdb.change("file-1.db", 0, noise(48<<10, uint64(40+k)))
	}
	b.serve(t, bdb)
	// b is the one that answers first, because it is listed first.
	stats, err := c.taker().Precopy(t.Context(), []Giver{b.giver(), a.giver()}, PrecopyConfig{Rounds: 3, Settle: 1 << 10})
	if err != nil {
		t.Fatal(err)
	}
	aBegun, _, _ := adb.counts()
	bBegun, _, _ := bdb.counts()
	if len(stats.Rounds) != 3 || bBegun != 3 || aBegun != 0 {
		t.Fatalf("%d rounds, %d snapshots at b and %d at a; want all three rounds from b", len(stats.Rounds), bBegun, aBegun)
	}
	// A later attempt, with a listed first, still continues with b.
	bdb.mu.Lock()
	bdb.onBegin = nil
	bdb.mu.Unlock()
	again := startNode(t, "joiner-again")
	again.dir = c.dir
	stats, err = again.taker().Precopy(t.Context(), []Giver{a.giver(), b.giver()}, PrecopyConfig{Rounds: 1})
	if err != nil {
		t.Fatal(err)
	}
	if aBegun, _, _ = adb.counts(); stats.Rounds[0].From != b.id || aBegun != 0 {
		t.Fatalf("the later attempt went to %s; its pre-copy was from %s", stats.Rounds[0].From, b.id)
	}
	if stats.Rounds[0].Sent > 128<<10 {
		t.Fatalf("continuing a pre-copy with its own giver sent %d bytes", stats.Rounds[0].Sent)
	}
}

// A node that restarts on the store of an earlier life pre-copies from that:
// the first round sends what the store lacks, not the store. And the store
// stays what it was, though the giver's log is replayed, in place, on files
// that began as second names for the store's.
func TestPrecopyStartsFromAnOldStore(t *testing.T) {
	const files, size = 4, 256 << 10
	g, c := startNode(t, "giver"), startNode(t, "joiner")
	fill(t, g.dir, files, size, 51)
	fill(t, c.dir, files, size, 51) // what the giver held when the node left
	// What the old store holds beside its database's files: the state of a
	// snapshot the node was in when it stopped, and a lock.
	write(t, filepath.Join(c.dir, fakeState), "active")
	write(t, filepath.Join(c.dir, "store.lock"), "")
	rewrite(t, filepath.Join(g.dir, "file-3.db"), 10<<10, noise(40<<10, 52))
	db := g.database(t)
	// While it pushes, the giver logs changes to files that the node's old
	// store holds byte for byte.
	db.onBegin = func(int) {
		db.change("file-0.db", 7, "written while the files were pushed")
		db.change("file-1.db", -1, noise(2<<10, 53))
	}
	g.serve(t, db)
	old := tree(t, c.dir)
	stats, err := c.taker().Precopy(t.Context(), []Giver{g.giver()}, PrecopyConfig{Rounds: 1})
	if err != nil {
		t.Fatal(err)
	}
	if sent := stats.Rounds[0].Sent; sent < 40<<10 || sent > files*size/4 {
		t.Fatalf("pre-copying over a store that lacked 40 KiB sent %d bytes of %d", sent, files*size)
	}
	if err := sameTree(tree(t, g.dir), tree(t, precopyBasis(c.dir))); err != nil {
		t.Fatalf("the pre-copy is not the giver's database: %v", err)
	}
	// The old store is the node's to open until the view change replaces it.
	if err := sameTree(old, tree(t, c.dir)); err != nil {
		t.Fatalf("a pre-copy changed the store: %v", err)
	}
}

// What a taker is not: it does not answer for anything, and a member's
// jsync side is open to nobody that the member has not asked. A member whose
// push is refused leaves snapshot mode all the same.
func TestPrecopyRequestsAreChecked(t *testing.T) {
	g, c := startNode(t, "giver"), startNode(t, "joiner")
	fill(t, g.dir, 1, 4<<10, 61)
	db := g.serve(t, nil)
	tk := c.taker()
	into, logs := c.dir+".x", c.dir+".y"
	for name, q := range map[string]precopyAsk{
		"a relative directory":         {Dir: "relative/store", LogDir: logs, Addr: c.addr, Sync: names.Sync + c.id},
		"a relative directory for log": {Dir: into, LogDir: "relative/log", Addr: c.addr, Sync: names.Sync + c.id},
		"no directory for the log":     {Dir: into, Addr: c.addr, Sync: names.Sync + c.id},
		"one directory for both":       {Dir: into, LogDir: into + "/", Addr: c.addr, Sync: names.Sync + c.id},
		"no address":                   {Dir: into, LogDir: logs, Sync: names.Sync + c.id},
		"no jsync service":             {Dir: into, LogDir: logs, Addr: c.addr},
	} {
		a, err := tk.ask(t.Context(), g.giver(), q)
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		if begun, _, _ := db.counts(); a.Err == "" || begun != 0 {
			t.Fatalf("%s: a member began a snapshot for a request it cannot serve (%+v)", name, a)
		}
	}
	// A push that the taker's gate does not expect is refused, and the
	// member reports that it could not push.
	var gate Gate
	if err := Listen(c.srv, names.Sync+c.id, &gate); err != nil {
		t.Fatal(err)
	}
	target := filepath.Join(filepath.Dir(c.dir), "unasked")
	a, err := tk.ask(t.Context(), g.giver(), precopyAsk{Dir: target, LogDir: target + "-log", Addr: c.addr, Sync: names.Sync + c.id})
	if err != nil {
		t.Fatal(err)
	}
	if a.Err == "" {
		t.Fatal("a push arrived through a gate that expected nobody")
	}
	if got := tree(t, filepath.Dir(c.dir)); len(got) != 0 {
		t.Fatalf("an unexpected push wrote %d files", len(got))
	}
	if begun, ended, frozen := db.counts(); begun != 1 || ended != 1 || frozen {
		t.Fatalf("after a refused push the database had begun %d snapshots and ended %d, in snapshot mode now: %v", begun, ended, frozen)
	}
	if left := beside(g.dir); len(left) != 0 {
		t.Fatalf("a refused push left %v beside the giver's store", left)
	}
	if got := tree(t, g.dir); len(got) != 1 {
		t.Fatalf("a refused push left its log in the giver's directory: %d files", len(got))
	}

	for name, bad := range map[string]Taker{
		"no server":            {Names: names, ID: "x", Addr: c.addr, Dir: c.dir, Replay: replayFake},
		"no id":                {Srv: c.srv, Names: names, Addr: c.addr, Dir: c.dir, Replay: replayFake},
		"a relative directory": {Srv: c.srv, Names: names, ID: "x", Addr: c.addr, Dir: "store", Replay: replayFake},
		"no way to replay":     {Srv: c.srv, Names: names, ID: "x", Addr: c.addr, Dir: c.dir},
	} {
		if _, err := bad.Precopy(t.Context(), []Giver{g.giver()}, PrecopyConfig{}); err == nil {
			t.Fatalf("a taker with %s pre-copied", name)
		}
	}
	if _, err := tk.Precopy(t.Context(), nil, PrecopyConfig{}); err == nil {
		t.Fatal("a pre-copy from nobody succeeded")
	}
	for name, bad := range map[string]Source{
		"no way into snapshot mode": {Srv: g.srv, Names: names, ID: "x", End: db.end},
		"no way out of it":          {Srv: g.srv, Names: names, ID: "x", Begin: db.begin},
	} {
		if err := ServePrecopy(bad); err == nil {
			t.Fatalf("a source with %s was accepted", name)
		}
	}
}

// A node that goes away in the middle of a round does not leave its giver
// in snapshot mode: the push ends with the node's circuit, and the giver's
// database leaves the mode and drops the log.
func TestGiverLeavesSnapshotModeWhenTheNodeGoesAway(t *testing.T) {
	g, c := startNode(t, "giver"), startNode(t, "joiner")
	fill(t, g.dir, 2, 256<<10, 71)
	db := g.database(t)
	entered, release := make(chan struct{}), make(chan struct{})
	db.onBegin = func(int) {
		db.change("file-0.db", -1, "logged for a node that has gone")
		close(entered)
		<-release
	}
	g.serve(t, db)
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() {
		_, err := c.taker().Precopy(ctx, []Giver{g.giver()}, PrecopyConfig{Rounds: 1})
		done <- err
	}()
	<-entered
	cancel()
	if err := <-done; err == nil {
		t.Fatal("a pre-copy that was given up reported success")
	}
	close(release)
	deadline := time.Now().Add(20 * time.Second)
	for {
		begun, ended, frozen := db.counts()
		if begun == 1 && ended == 1 && !frozen {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("the giver's database began %d snapshots and ended %d, in snapshot mode now: %v", begun, ended, frozen)
		}
		time.Sleep(5 * time.Millisecond)
	}
	// What was logged is in the database. The log, as files, is gone.
	if got := read(t, filepath.Join(g.dir, "file-0.db")); !strings.HasSuffix(got, "logged for a node that has gone") {
		t.Fatal("what the database logged in snapshot mode was lost with the push")
	}
	deadline = time.Now().Add(20 * time.Second)
	for len(beside(g.dir)) != 0 || len(tree(t, g.dir)) != 2 {
		if time.Now().After(deadline) {
			t.Fatalf("left by a round that was given up: %v beside the giver's store, %d files in it", beside(g.dir), len(tree(t, g.dir)))
		}
		time.Sleep(5 * time.Millisecond)
	}
	if left := beside(c.dir); len(left) != 0 {
		t.Fatalf("left beside the store of the node that gave up: %v", left)
	}
}

// space stands in for the free space of the giver's disk: free(k) is what
// the k-th look finds.
func space(t *testing.T, free func(look int) (int64, error)) *int {
	t.Helper()
	native, every := freeSpace, roomEvery
	t.Cleanup(func() { freeSpace, roomEvery = native, every })
	looks := new(int)
	var mu sync.Mutex
	freeSpace = func(string) (int64, error) {
		mu.Lock()
		defer mu.Unlock()
		*looks++
		return free(*looks)
	}
	roomEvery = 100 * time.Microsecond
	return looks
}

// Leaving snapshot mode takes room: YogaDB writes the database's files a
// second time. A member whose disk lacks it does not let a push begin, and
// gives up one that is under way when what its database logs eats into the
// room. Either way it leaves snapshot mode at once, while it still can. A
// member that cannot ask how much is free, or has no call to ask with, gives
// the pre-copy.
func TestGiverKeepsRoomToLeaveSnapshotMode(t *testing.T) {
	const files, size = 4, 4 << 20
	const whole = files * size
	plenty := int64(whole + 2*endReserve)
	for _, tc := range []struct {
		name  string
		free  func(look int) (int64, error)
		grows bool // the database logs while it pushes
		once  bool // the giver looks before the push and not again
		want  string
	}{
		{name: "room for another copy of the store", free: func(int) (int64, error) { return plenty, nil }},
		{name: "a disk that is nearly full", want: "to leave snapshot mode", once: true,
			free: func(int) (int64, error) { return whole + endReserve - 1, nil }},
		{name: "a disk that fills while the files are pushed", want: "to leave snapshot mode",
			free: func(look int) (int64, error) {
				if look == 1 {
					return plenty, nil
				}
				return whole / 2, nil
			}},
		{name: "a database that logs into the room it needs", want: "to leave snapshot mode", grows: true,
			free: func(int) (int64, error) { return whole + endReserve + 1<<20, nil }},
		{name: "a disk that cannot be asked", free: func(int) (int64, error) { return 0, errors.New("statfs: not supported") }},
		{name: "a system with no call to ask with", free: nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var looks *int
			if tc.free != nil {
				looks = space(t, tc.free)
			} else {
				looks = space(t, nil)
				freeSpace = nil
			}
			if tc.once {
				roomEvery = time.Hour
			}
			g, c := startNode(t, "giver"), startNode(t, "joiner")
			fill(t, g.dir, files, size, 91)
			db := g.database(t)
			if tc.grows {
				// What a database in snapshot mode writes beside its files.
				db.onBegin = func(int) { write(t, filepath.Join(g.dir, "overlay", "pages"), noise(1<<20, 92)) }
			}
			g.serve(t, db)
			stats, err := c.taker().Precopy(t.Context(), []Giver{g.giver()}, PrecopyConfig{Rounds: 1})
			if tc.grows {
				os.RemoveAll(filepath.Join(g.dir, "overlay"))
			}
			begun, ended, frozen := db.counts()
			if begun != 1 || ended != 1 || frozen {
				t.Fatalf("the database began %d snapshots and ended %d, in snapshot mode now: %v", begun, ended, frozen)
			}
			if left := beside(g.dir); len(left) != 0 {
				t.Fatalf("left beside the giver's store: %v", left)
			}
			if tc.want == "" {
				if err != nil || len(stats.Rounds) != 1 {
					t.Fatalf("pre-copy: %+v, %v", stats, err)
				}
				if tc.free != nil && *looks == 0 {
					t.Fatal("the giver never looked at how much room it had")
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("pre-copy from a member short of room: %v", err)
			}
			if left := beside(c.dir); len(left) != 0 {
				t.Fatalf("left beside the node's store: %v", left)
			}
		})
	}
}

// A copy of a member's store directory that reaches the node by other means
// serves as its pre-copy.
func TestSetPrecopy(t *testing.T) {
	base := t.TempDir()
	dir := filepath.Join(base, "store")
	carried := filepath.Join(base, "carried-over")
	files := map[string]string{"a.db": "from a backup", "sub/b.db": "b"}
	for name, data := range files {
		write(t, filepath.Join(carried, name), data)
	}
	precopyFor(t, dir, "earlier", map[string]string{"old.db": "an earlier pre-copy"})
	if err := SetPrecopy(dir, carried, "member-3"); err != nil {
		t.Fatal(err)
	}
	if got := PrecopyGiver(dir); got != "member-3" {
		t.Fatalf("giver %q", got)
	}
	if err := sameTree(files, tree(t, precopyBasis(dir))); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(carried); err == nil {
		t.Fatal("the directory was copied, not moved")
	}
	if left := beside(dir); len(left) != 1 {
		t.Fatalf("beside the store: %v", left)
	}
	// Nobody's in particular.
	write(t, filepath.Join(carried, "a.db"), "again")
	if err := SetPrecopy(dir, carried, ""); err != nil {
		t.Fatal(err)
	}
	if PrecopyGiver(dir) != "" || read(t, filepath.Join(precopyBasis(dir), "a.db")) != "again" {
		t.Fatal("the pre-copy was not replaced")
	}
	if err := SetPrecopy(dir, filepath.Join(base, "missing"), "x"); err == nil {
		t.Fatal("a directory that is not there became a pre-copy")
	}
	if left := beside(dir); len(left) != 1 || left[0] != dir+precopyMark {
		t.Fatalf("a failed SetPrecopy left %v", left)
	}
}

// Before a log is replayed on a staging directory, every file there that is
// only a second name for a file of the store becomes a file of the node's
// own: a clone where the filesystem makes those, and a copy where it does
// not, where it refuses, and on a system that has no call to clone with at
// all. Files that the push wrote anew are left alone.
func TestReplayWritesToNoFileOfTheStore(t *testing.T) {
	native := reflink
	t.Cleanup(func() { reflink = native })
	asked := 0
	for _, mode := range []struct {
		name  string
		clone func(src, dst string) error
		asks  int // how often the clone call may be made; -1 for any
	}{
		{"as this filesystem allows", native, -1},
		{"a system with no call to clone with, like Windows", nil, 0},
		{"a filesystem that refuses to clone, like ext4", func(src, dst string) error {
			asked++
			// A refused clone can leave the file it created.
			if err := os.WriteFile(dst, []byte("partial"), 0600); err != nil {
				return err
			}
			return errors.New("operation not supported")
		}, 1},
		{"a filesystem that clones", func(src, dst string) error {
			asked++
			_, err := copyFile(src, dst, 0600)
			return err
		}, 3},
	} {
		t.Run(mode.name, func(t *testing.T) {
			reflink, asked = mode.clone, 0
			dir := filepath.Join(t.TempDir(), "store")
			write(t, filepath.Join(dir, "a.db"), strings.Repeat("a", 1<<20))
			write(t, filepath.Join(dir, "sub", "b.db"), "bbbb")
			write(t, filepath.Join(dir, "empty.db"), "")
			write(t, filepath.Join(dir, "pushed.db"), "the store's")
			before := tree(t, dir)
			staging, err := Stage(dir)
			if err != nil {
				t.Fatal(err)
			}
			// What a push does to a file that differs: a new one, renamed
			// over the name.
			write(t, filepath.Join(staging, "pushed.db.new"), "the giver's")
			if err := os.Rename(filepath.Join(staging, "pushed.db.new"), filepath.Join(staging, "pushed.db")); err != nil {
				t.Fatal(err)
			}
			pushed, err := os.Stat(filepath.Join(staging, "pushed.db"))
			if err != nil {
				t.Fatal(err)
			}
			if err := unshare(staging, dir); err != nil {
				t.Fatal(err)
			}
			if mode.asks >= 0 && asked != mode.asks && runtime.GOOS != "darwin" {
				t.Fatalf("the clone call was made %d times; want %d", asked, mode.asks)
			}
			after, err := os.Stat(filepath.Join(staging, "pushed.db"))
			if err != nil || !os.SameFile(pushed, after) {
				t.Fatalf("a file the push had written was copied again (%v)", err)
			}
			want := map[string]string{"a.db": before["a.db"], filepath.Join("sub", "b.db"): "bbbb", "empty.db": "", "pushed.db": "the giver's"}
			if err := sameTree(want, tree(t, staging)); err != nil {
				t.Fatalf("the staging directory after its files were made its own: %v", err)
			}
			// A replay writes in place. Nothing of it reaches the store.
			rewrite(t, filepath.Join(staging, "a.db"), 4096, "REPLAYED IN PLACE")
			rewrite(t, filepath.Join(staging, "sub", "b.db"), 0, "BB")
			rewrite(t, filepath.Join(staging, "empty.db"), 0, "no longer empty")
			if err := sameTree(before, tree(t, dir)); err != nil {
				t.Fatalf("a write to the staging directory reached the store: %v", err)
			}
			// With nothing to start from there is nothing to do.
			if err := unshare(staging, ""); err != nil {
				t.Fatal(err)
			}
		})
	}
}

// A directory that a database is to open for a replay holds the files the
// giver froze and nothing else, whatever it started with.
func TestKeepOnly(t *testing.T) {
	dir := t.TempDir()
	for _, name := range []string{"a.db", "b.db", fakeState, "store.lock", filepath.Join("snapshot-7", "pages")} {
		write(t, filepath.Join(dir, name), name)
	}
	if err := keepOnly(dir, []string{"a.db", "b.db"}); err != nil {
		t.Fatal(err)
	}
	if err := sameTree(map[string]string{"a.db": "a.db", "b.db": "b.db"}, tree(t, dir)); err != nil {
		t.Fatal(err)
	}
	for name, names := range map[string][]string{
		"a file that is not there":       {"a.db", "b.db", "c.db"},
		"a file named twice":             {"a.db", "a.db"},
		"a path out of the directory":    {"a.db", filepath.Join("..", filepath.Base(dir), "b.db")},
		"no files at all":                nil,
		"a directory in place of a file": {"a.db", "sub"},
	} {
		d := t.TempDir()
		write(t, filepath.Join(d, "a.db"), "a")
		write(t, filepath.Join(d, "b.db"), "b")
		write(t, filepath.Join(d, "sub", "x"), "x")
		if err := keepOnly(d, names); err == nil {
			t.Fatalf("%s: accepted", name)
		}
	}
}

// otherFilesystem returns a directory that is not on the filesystem of
// t.TempDir(), where the machine has one.
func otherFilesystem(t *testing.T, here string) string {
	t.Helper()
	for _, base := range []string{"/dev/shm", os.Getenv("XDG_RUNTIME_DIR"), "/tmp", "/var/tmp"} {
		if base == "" {
			continue
		}
		dir, err := os.MkdirTemp(base, "storesync-test-")
		if err != nil {
			continue
		}
		t.Cleanup(func() { os.RemoveAll(dir) })
		write(t, filepath.Join(dir, "probe"), "x")
		err = os.Rename(filepath.Join(dir, "probe"), filepath.Join(here, "probe"))
		os.Remove(filepath.Join(dir, "probe"))
		os.Remove(filepath.Join(here, "probe"))
		if err != nil {
			return dir
		}
	}
	t.Skip("no second filesystem to test with")
	return ""
}

// The giver's scratch directory is beside its store and normally on its
// filesystem: the frozen files get second names there and the log is renamed
// into it. Where the two are on different filesystems, as when the store
// directory is itself a mount point, neither is possible, and both fall back
// to a copy.
func TestGiverScratchOnAnotherFilesystem(t *testing.T) {
	here := t.TempDir()
	there := otherFilesystem(t, here)
	write(t, filepath.Join(there, "a.db"), strings.Repeat("frozen ", 1000))
	write(t, filepath.Join(there, "b.db"), "")
	if err := os.Link(filepath.Join(there, "a.db"), filepath.Join(here, "probe-link")); err == nil {
		t.Skip("this system links across filesystems")
	}
	names, size, err := viewOf([]string{filepath.Join(there, "a.db"), filepath.Join(there, "b.db")}, filepath.Join(here, viewDir))
	if err != nil {
		t.Fatalf("names for frozen files on another filesystem: %v", err)
	}
	if !slices.Equal(names, []string{"a.db", "b.db"}) || size != 7000 {
		t.Fatalf("view of %v, %d bytes", names, size)
	}
	if err := sameTree(tree(t, there), tree(t, filepath.Join(here, viewDir))); err != nil {
		t.Fatal(err)
	}

	export := filepath.Join(there, "export")
	log := []string{filepath.Join(export, "z"), filepath.Join(export, "a")}
	write(t, log[0], "first")
	write(t, log[1], "second")
	into := filepath.Join(here, logDir)
	if err := os.Mkdir(into, 0700); err != nil {
		t.Fatal(err)
	}
	n, bytes, err := moveLog(log, into)
	if err != nil || n != 2 || bytes != int64(len("first")+len("second")) {
		t.Fatalf("moved %d files of %d bytes: %v", n, bytes, err)
	}
	if err := sameTree(map[string]string{logName(0): "first", logName(1): "second"}, tree(t, into)); err != nil {
		t.Fatal(err)
	}
	if left := tree(t, export); len(left) != 0 {
		t.Fatalf("a moved log left %d files where it was", len(left))
	}
}

// What a giver does with a log, on one filesystem: the files keep the order
// of the slice, whatever they are called, and a log that cannot be moved
// whole is left nowhere.
func TestMoveLog(t *testing.T) {
	base := t.TempDir()
	export := filepath.Join(base, "store", "export")
	log := []string{filepath.Join(export, "9"), filepath.Join(export, "1"), filepath.Join(export, "5")}
	for i, p := range log {
		write(t, p, fmt.Sprint("part ", i))
	}
	into := filepath.Join(base, "scratch")
	if err := os.Mkdir(into, 0700); err != nil {
		t.Fatal(err)
	}
	if n, size, err := moveLog(log, into); err != nil || n != 3 || size != 18 {
		t.Fatalf("moved %d files of %d bytes: %v", n, size, err)
	}
	if err := sameTree(map[string]string{logName(0): "part 0", logName(1): "part 1", logName(2): "part 2"}, tree(t, into)); err != nil {
		t.Fatal(err)
	}

	// The second of three is missing: the third is not left behind.
	for _, i := range []int{0, 2} {
		write(t, log[i], "again")
	}
	other := filepath.Join(base, "scratch2")
	if err := os.Mkdir(other, 0700); err != nil {
		t.Fatal(err)
	}
	if _, _, err := moveLog(log, other); err == nil {
		t.Fatal("a log with a file missing was moved")
	}
	if left := tree(t, export); len(left) != 0 {
		t.Fatalf("a log that could not be moved left %d files in the database's directory", len(left))
	}
	if err := RemoveLog(log); err != nil {
		t.Fatalf("removing a log that is already gone: %v", err)
	}
}
