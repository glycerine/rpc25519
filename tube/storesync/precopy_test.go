package storesync

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	rpc "github.com/glycerine/rpc25519"
	"github.com/glycerine/rpc25519/tube"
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

// A snapshot is one moment of the store and stays that moment: the database
// is opened again as soon as it is made, and rewrites its files in place.
// That is so whether the filesystem clones or the files have to be copied,
// and on a system that has no call to clone with at all.
func TestSnapshotIsIndependentOfTheStore(t *testing.T) {
	native := reflink
	t.Cleanup(func() { reflink = native })
	asked := 0
	modes := []struct {
		name   string
		clone  func(src, dst string) error
		cloned func(files int) int // how many files the stats must report as cloned; -1 for either
		asks   int                 // how often the clone call may be made; -1 for any
	}{
		{"as this filesystem allows", native, func(int) int { return -1 }, -1},
		{"a system with no call to clone with, like Windows", nil, func(int) int { return 0 }, 0},
		{"a filesystem that refuses to clone, like ext4", func(src, dst string) error {
			asked++
			// A refused clone can leave the file it created.
			if err := os.WriteFile(dst, []byte("partial"), 0600); err != nil {
				return err
			}
			return errors.New("operation not supported")
		}, func(int) int { return 0 }, 1},
		{"a filesystem that clones", func(src, dst string) error {
			asked++
			_, err := copyFile(src, dst, 0600, time.Time{}, 0)
			return err
		}, func(files int) int { return files }, 3},
	}
	for _, mode := range modes {
		t.Run(mode.name, func(t *testing.T) {
			reflink, asked = mode.clone, 0
			dir := filepath.Join(t.TempDir(), "store")
			write(t, filepath.Join(dir, "a.db"), strings.Repeat("a", 1<<20))
			write(t, filepath.Join(dir, "sub", "b.db"), "bbbb")
			write(t, filepath.Join(dir, "empty.lock"), "")
			before := tree(t, dir)

			snap, stats, err := Snapshot(dir, 0)
			if err != nil {
				t.Fatal(err)
			}
			if stats.Files != 3 || stats.Bytes != 1<<20+4 {
				t.Fatalf("stats %+v; want 3 files, %d bytes", stats, 1<<20+4)
			}
			if want := mode.cloned(stats.Files); want >= 0 && stats.Cloned != want {
				t.Fatalf("%d files reported cloned; want %d", stats.Cloned, want)
			}
			if stats.Cloned != 0 && stats.Cloned != stats.Files {
				t.Fatalf("%d of %d files cloned: one filesystem clones all or none", stats.Cloned, stats.Files)
			}
			if mode.asks >= 0 && asked != mode.asks {
				t.Fatalf("the clone call was made %d times; want %d", asked, mode.asks)
			}
			t.Logf("%d of %d files were copy-on-write clones", stats.Cloned, stats.Files)
			if err := sameTree(before, tree(t, snap)); err != nil {
				t.Fatalf("the snapshot is not the store: %v", err)
			}
			if !strings.HasPrefix(snap, dir+snapshotMark) {
				t.Fatalf("snapshot at %q is not beside the store", snap)
			}

			// The store moves on. The snapshot does not.
			rewrite(t, filepath.Join(dir, "a.db"), 4096, "REWRITTEN IN PLACE")
			rewrite(t, filepath.Join(dir, "sub", "b.db"), 0, "BB")
			write(t, filepath.Join(dir, "c.db"), "new file")
			if err := sameTree(before, tree(t, snap)); err != nil {
				t.Fatalf("the snapshot changed with the store: %v", err)
			}
			// And the other way round.
			rewrite(t, filepath.Join(snap, "a.db"), 0, "written to the snapshot")
			if got := read(t, filepath.Join(dir, "a.db")); strings.HasPrefix(got, "written") {
				t.Fatal("a write to the snapshot reached the store")
			}

			// A giver that stops leaves its snapshot; the next start removes it.
			if err := Clean(dir); err != nil {
				t.Fatal(err)
			}
			if _, err := os.Stat(snap); err == nil {
				t.Fatal("Clean left a snapshot beside the store")
			}
			if read(t, filepath.Join(dir, "c.db")) != "new file" {
				t.Fatal("Clean changed the store")
			}
		})
	}
}

// Why a snapshot is not made the way a staging directory is. Staging gives
// each file a second name, which is all jsync needs to compare against. On
// Linux that is a hard link, and a file rewritten in place changes under
// both names.
func TestStagingLinkIsNotASnapshot(t *testing.T) {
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
	if left, _ := filepath.Glob(dir + ".*"); len(left) != 0 {
		t.Fatalf("left beside the store after Commit: %v", left)
	}
}

// Clean runs before a store is opened. The node made its pre-copy just
// before that, to join with, so Clean must leave it.
func TestCleanKeepsThePrecopy(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "store")
	write(t, filepath.Join(dir, "a.db"), "a")
	precopyFor(t, dir, "g", map[string]string{"a.db": "pre"})
	// A pre-copy round that was interrupted, and a snapshot of a pre-copy
	// this node was giving.
	write(t, filepath.Join(dir+stagingMark+"x", "a.db"), "half")
	write(t, filepath.Join(dir+snapshotMark+"y", "a.db"), "snap")
	if err := Clean(dir); err != nil {
		t.Fatal(err)
	}
	left, _ := filepath.Glob(dir + ".*")
	if len(left) != 1 || left[0] != dir+precopyMark || PrecopyGiver(dir) != "g" {
		t.Fatalf("beside the store after Clean: %v", left)
	}
	if err := DropPrecopy(dir); err != nil {
		t.Fatal(err)
	}
	if left, _ := filepath.Glob(dir + ".*"); len(left) != 0 {
		t.Fatalf("beside the store after DropPrecopy: %v", left)
	}
	if err := DropPrecopy(dir); err != nil {
		t.Fatalf("dropping a pre-copy that is not there: %v", err)
	}
}

// The tests below run the pre-copy protocol between rpc25519 servers on real
// sockets. The "store" is a directory of plain files, which is all that
// storesync knows of one; Hermes and ZeusDB test it with their databases.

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
	return &node{id: id, srv: srv, addr: "tcp://" + addr.String(), dir: filepath.Join(t.TempDir(), "store")}
}

func (n *node) giver() Giver { return Giver{ID: n.id, Addr: n.addr} }

func (n *node) taker() Taker {
	return Taker{Srv: n.srv, Base: "srv_" + n.id, Names: names, ID: n.id, Addr: n.addr, Dir: n.dir}
}

// serve makes n a giver. after runs once each snapshot has been made, with
// its number: it stands for the writes a serving member takes while the
// snapshot is pushed.
func (n *node) serve(t *testing.T, after func(k int)) *atomic.Int64 {
	t.Helper()
	var made atomic.Int64
	err := ServePrecopy(Source{Srv: n.srv, Base: "srv_" + n.id, Names: names, ID: n.id,
		Snapshot: func(ctx context.Context) (string, SnapshotStats, error) {
			start := time.Now()
			snap, stats, err := Snapshot(n.dir, 0)
			stats.Paused = time.Since(start)
			if k := int(made.Add(1)); err == nil && after != nil {
				after(k)
			}
			return snap, stats, err
		}})
	if err != nil {
		t.Fatal(err)
	}
	return &made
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
	sent, err := Push(ctx, giver.srv, "srv_"+giver.id, names.Sync+giver.id, service, taker.addr, giver.dir, staging)
	gate.Expect("")
	if err != nil {
		t.Fatal(err)
	}
	if err := Commit(taker.dir, staging); err != nil {
		t.Fatal(err)
	}
	return sent
}

// A node pre-copies in rounds while the giver keeps changing, each round
// sending what changed during the one before, and stops when a round sends
// little. The view change then has little left to send.
func TestPrecopyRoundsSendOnlyWhatChanged(t *testing.T) {
	const files, size = 4, 512 << 10
	g, c := startNode(t, "giver"), startNode(t, "joiner")
	fill(t, g.dir, files, size, 1)
	// While the first snapshot is pushed, 64 KiB of one file are rewritten
	// in place. While the second is pushed, nothing changes.
	made := g.serve(t, func(k int) {
		if k == 1 {
			rewrite(t, filepath.Join(g.dir, "file-2.db"), 100<<10, noise(64<<10, 7))
		}
	})

	stats, err := c.taker().Precopy(t.Context(), []Giver{g.giver()}, PrecopyConfig{Rounds: 5, Settle: 16 << 10})
	if err != nil {
		t.Fatal(err)
	}
	for i, r := range stats.Rounds {
		t.Logf("round %d: %d bytes sent in %v; snapshot of %d files, %d bytes, %d cloned, made in %v",
			i+1, r.Sent, r.Took, r.Snapshot.Files, r.Snapshot.Bytes, r.Snapshot.Cloned, r.Snapshot.Paused)
	}
	if len(stats.Rounds) != 3 || made.Load() != 3 {
		t.Fatalf("%d rounds, %d snapshots; want three: the store, what changed during that, and a round that settles", len(stats.Rounds), made.Load())
	}
	whole := int64(files * size)
	first, second, third := stats.Rounds[0], stats.Rounds[1], stats.Rounds[2]
	if first.Sent < whole || first.Snapshot.Files != files || first.Snapshot.Bytes != whole || first.From != g.id {
		t.Fatalf("first round %+v; want the whole %d-byte store from %s", first, whole, g.id)
	}
	if second.Sent < 64<<10 || second.Sent > whole/4 {
		t.Fatalf("second round sent %d bytes; 64 KiB of the %d-byte store had changed", second.Sent, whole)
	}
	if third.Sent > 16<<10 {
		t.Fatalf("third round sent %d bytes though nothing had changed", third.Sent)
	}
	if stats.Sent() != first.Sent+second.Sent+third.Sent {
		t.Fatalf("total %d", stats.Sent())
	}

	// The pre-copy is the giver's directory, beside a store that the node
	// does not have yet. The giver is as it was, with nothing left beside it.
	if got := PrecopyGiver(c.dir); got != g.id {
		t.Fatalf("pre-copy giver %q; want %q", got, g.id)
	}
	if err := sameTree(tree(t, g.dir), tree(t, precopyBasis(c.dir))); err != nil {
		t.Fatalf("the pre-copy is not the giver's directory: %v", err)
	}
	if _, err := os.Stat(c.dir); err == nil {
		t.Fatal("a pre-copy created the store")
	}
	if left, _ := filepath.Glob(g.dir + ".*"); len(left) != 0 {
		t.Fatalf("left beside the giver's store: %v", left)
	}
	if left, _ := filepath.Glob(c.dir + ".*"); len(left) != 1 {
		t.Fatalf("beside the joiner's store: %v; want the pre-copy alone", left)
	}

	// The node joins. Its store is empty; the giver has taken 32 KiB more.
	rewrite(t, filepath.Join(g.dir, "file-0.db"), 200<<10, noise(32<<10, 8))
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
	if left, _ := filepath.Glob(c.dir + ".*"); len(left) != 0 {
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

// A round that fails leaves the pre-copy of the round before, and nothing
// else beside the store.
func TestFailedRoundKeepsTheEarlierPrecopy(t *testing.T) {
	g, c := startNode(t, "giver"), startNode(t, "joiner")
	fill(t, g.dir, 2, 128<<10, 5)
	fail := errors.New("the member is in the middle of a view change")
	var refuse atomic.Bool
	err := ServePrecopy(Source{Srv: g.srv, Base: "srv_giver", Names: names, ID: g.id,
		Snapshot: func(ctx context.Context) (string, SnapshotStats, error) {
			if refuse.Load() {
				return "", SnapshotStats{}, fail
			}
			return Snapshot(g.dir, 0)
		}})
	if err != nil {
		t.Fatal(err)
	}
	// One taker for both attempts: a node registers its jsync side once.
	var gate Gate
	tk := c.taker()
	if err := Listen(c.srv, names.Sync+c.id, &gate); err != nil {
		t.Fatal(err)
	}
	if _, err := tk.round(t.Context(), &gate, c.dir, g.giver()); err != nil {
		t.Fatal(err)
	}
	was := tree(t, precopyBasis(c.dir))

	refuse.Store(true)
	rewrite(t, filepath.Join(g.dir, "file-0.db"), 0, noise(8<<10, 6))
	if _, err := tk.round(t.Context(), &gate, c.dir, g.giver()); err == nil || !strings.Contains(err.Error(), fail.Error()) {
		t.Fatalf("round against a member that refuses: %v", err)
	}
	if err := sameTree(was, tree(t, precopyBasis(c.dir))); err != nil {
		t.Fatalf("a failed round changed the pre-copy: %v", err)
	}
	if left, _ := filepath.Glob(c.dir + ".*"); len(left) != 1 || left[0] != c.dir+precopyMark {
		t.Fatalf("beside the store after a failed round: %v", left)
	}
	if left, _ := filepath.Glob(g.dir + ".*"); len(left) != 0 {
		t.Fatalf("left beside the giver's store: %v", left)
	}
}

// A member gives one pre-copy at a time: each costs it a snapshot and a
// reading of its whole store. A node that finds it busy asks the next.
func TestBusyGiverIsPassedOver(t *testing.T) {
	a, b := startNode(t, "a"), startNode(t, "b")
	first, second := startNode(t, "first"), startNode(t, "second")
	fill(t, a.dir, 2, 64<<10, 21)
	fill(t, b.dir, 2, 64<<10, 22)
	entered, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	err := ServePrecopy(Source{Srv: a.srv, Base: "srv_a", Names: names, ID: a.id,
		Snapshot: func(ctx context.Context) (string, SnapshotStats, error) {
			once.Do(func() { close(entered) })
			<-release
			return Snapshot(a.dir, 0)
		}})
	if err != nil {
		t.Fatal(err)
	}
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
	if left, _ := filepath.Glob(third.dir + ".*"); len(left) != 0 {
		t.Fatalf("left beside the store of a node that was given nothing: %v", left)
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
	aMade := a.serve(t, nil)
	bMade := b.serve(t, func(k int) {
		rewrite(t, filepath.Join(b.dir, "file-1.db"), 0, noise(48<<10, uint64(40+k)))
	})
	// b is listed second and a refuses nothing, so a would be asked first:
	// make b the one that answers by listing it first.
	stats, err := c.taker().Precopy(t.Context(), []Giver{b.giver(), a.giver()}, PrecopyConfig{Rounds: 3, Settle: 1 << 10})
	if err != nil {
		t.Fatal(err)
	}
	if len(stats.Rounds) != 3 || bMade.Load() != 3 || aMade.Load() != 0 {
		t.Fatalf("%d rounds, %d snapshots at b and %d at a; want all three rounds from b", len(stats.Rounds), bMade.Load(), aMade.Load())
	}
	// A later attempt, with a listed first, still continues with b.
	again := startNode(t, "joiner-again")
	again.dir = c.dir
	stats, err = again.taker().Precopy(t.Context(), []Giver{a.giver(), b.giver()}, PrecopyConfig{Rounds: 1})
	if err != nil {
		t.Fatal(err)
	}
	if stats.Rounds[0].From != b.id || aMade.Load() != 0 {
		t.Fatalf("the later attempt went to %s; its pre-copy was from %s", stats.Rounds[0].From, b.id)
	}
	if stats.Rounds[0].Sent > 128<<10 {
		t.Fatalf("continuing a pre-copy with its own giver sent %d bytes", stats.Rounds[0].Sent)
	}
}

// A node that restarts on the store of an earlier life pre-copies from that:
// the first round sends what the store lacks, not the store.
func TestPrecopyStartsFromAnOldStore(t *testing.T) {
	const files, size = 4, 256 << 10
	g, c := startNode(t, "giver"), startNode(t, "joiner")
	fill(t, g.dir, files, size, 51)
	fill(t, c.dir, files, size, 51) // what the giver held when the node left
	rewrite(t, filepath.Join(g.dir, "file-3.db"), 10<<10, noise(40<<10, 52))
	g.serve(t, nil)
	old := tree(t, c.dir)
	stats, err := c.taker().Precopy(t.Context(), []Giver{g.giver()}, PrecopyConfig{Rounds: 1})
	if err != nil {
		t.Fatal(err)
	}
	if sent := stats.Rounds[0].Sent; sent < 40<<10 || sent > files*size/4 {
		t.Fatalf("pre-copying over a store that lacked 40 KiB sent %d bytes of %d", sent, files*size)
	}
	if err := sameTree(tree(t, g.dir), tree(t, precopyBasis(c.dir))); err != nil {
		t.Fatal(err)
	}
	// The old store is the node's to open until the view change replaces it.
	if err := sameTree(old, tree(t, c.dir)); err != nil {
		t.Fatalf("a pre-copy changed the store: %v", err)
	}
}

// What a taker is not: it does not answer for anything, and a member's
// jsync side is open to nobody that the member has not asked.
func TestPrecopyRequestsAreChecked(t *testing.T) {
	g, c := startNode(t, "giver"), startNode(t, "joiner")
	fill(t, g.dir, 1, 4<<10, 61)
	made := g.serve(t, nil)
	tk := c.taker()
	for name, q := range map[string]precopyAsk{
		"a relative directory": {Dir: "relative/store", Addr: c.addr, Sync: names.Sync + c.id},
		"no address":           {Dir: c.dir + ".x", Sync: names.Sync + c.id},
		"no jsync service":     {Dir: c.dir + ".x", Addr: c.addr},
	} {
		a, err := tk.ask(t.Context(), g.giver(), q)
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		if a.Err == "" || made.Load() != 0 {
			t.Fatalf("%s: a member made a snapshot for a request it cannot serve (%+v)", name, a)
		}
	}
	// A push that the taker's gate does not expect is refused, and the
	// member reports that it could not push.
	var gate Gate
	if err := Listen(c.srv, names.Sync+c.id, &gate); err != nil {
		t.Fatal(err)
	}
	target := filepath.Join(filepath.Dir(c.dir), "unasked")
	a, err := tk.ask(t.Context(), g.giver(), precopyAsk{Dir: target, Addr: c.addr, Sync: names.Sync + c.id})
	if err != nil {
		t.Fatal(err)
	}
	if a.Err == "" {
		t.Fatal("a push arrived through a gate that expected nobody")
	}
	if got := tree(t, filepath.Dir(c.dir)); len(got) != 0 {
		t.Fatalf("an unexpected push wrote %d files", len(got))
	}
	if left, _ := filepath.Glob(g.dir + ".*"); len(left) != 0 {
		t.Fatalf("a refused push left a snapshot beside the giver's store: %v", left)
	}

	for name, bad := range map[string]Taker{
		"no server":            {Names: names, ID: "x", Addr: c.addr, Dir: c.dir},
		"no id":                {Srv: c.srv, Names: names, Addr: c.addr, Dir: c.dir},
		"a relative directory": {Srv: c.srv, Names: names, ID: "x", Addr: c.addr, Dir: "store"},
	} {
		if _, err := bad.Precopy(t.Context(), []Giver{g.giver()}, PrecopyConfig{}); err == nil {
			t.Fatalf("a taker with %s pre-copied", name)
		}
	}
	if _, err := tk.Precopy(t.Context(), nil, PrecopyConfig{}); err == nil {
		t.Fatal("a pre-copy from nobody succeeded")
	}
	if err := ServePrecopy(Source{Srv: g.srv, Names: names, ID: "x"}); err == nil {
		t.Fatal("a source without a snapshot function was accepted")
	}
	if !bytes.Contains([]byte(errBusy), []byte("busy")) {
		t.Fatal("setup")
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
	if left, _ := filepath.Glob(dir + ".*"); len(left) != 1 {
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
	if left, _ := filepath.Glob(dir + ".*"); len(left) != 1 || left[0] != dir+precopyMark {
		t.Fatalf("a failed SetPrecopy left %v", left)
	}
}

// cloning stands in for a filesystem that clones, and copying for one that
// does not, whatever the tests run on.
func cloning(t *testing.T, can bool) {
	t.Helper()
	native := reflink
	t.Cleanup(func() { reflink = native })
	reflink = nil
	if can {
		reflink = func(src, dst string) error {
			_, err := copyFile(src, dst, 0600, time.Time{}, 0)
			return err
		}
	}
}

// A member does not keep its database closed for longer than it allows. A
// snapshot that has to copy and is not done in time is given up, and nothing
// is left of it. Cloning is not subject to the limit: it does not take time.
func TestSnapshotGivesUpAtItsLimit(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "store")
	fill(t, dir, 3, 4<<20, 71)
	write(t, filepath.Join(dir, "sub", "small.db"), "x")

	cloning(t, false)
	snap, stats, err := Snapshot(dir, time.Nanosecond)
	if !errors.Is(err, ErrSnapshotSlow) || snap != "" {
		t.Fatalf("a copy with a nanosecond to finish gave %q, %v", snap, err)
	}
	if left, _ := filepath.Glob(dir + ".*"); len(left) != 0 {
		t.Fatalf("a snapshot that was given up left %v", left)
	}
	// Given time, the same copy completes.
	snap, stats, err = Snapshot(dir, time.Minute)
	if err != nil || stats.Files != 4 || stats.Cloned != 0 {
		t.Fatalf("a copy with a minute to finish: %+v, %v", stats, err)
	}
	if err := sameTree(tree(t, dir), tree(t, snap)); err != nil {
		t.Fatal(err)
	}
	Discard(snap)

	cloning(t, true)
	snap, stats, err = Snapshot(dir, time.Nanosecond)
	if err != nil || stats.Cloned != stats.Files {
		t.Fatalf("clones under a limit: %+v, %v", stats, err)
	}
	Discard(snap)
}

// A member can tell, with its database open, how long a snapshot would keep
// it closed: no time where the filesystem clones, and the time to copy the
// store where it does not. Asking leaves nothing behind.
func TestEstimateSnapshot(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "store")
	fill(t, dir, 3, 4<<20, 72)
	write(t, filepath.Join(dir, "sub", "small.db"), "x")
	const bytes = 3*4<<20 + 1

	cloning(t, false)
	need, stats, err := EstimateSnapshot(dir)
	if err != nil || need <= 0 || stats.Files != 4 || stats.Bytes != bytes || stats.Cloned != 0 {
		t.Fatalf("where files are copied: %v for %+v, %v", need, stats, err)
	}
	// The estimate is the store at the rate of the sample: of the order of
	// what the copy then takes.
	start := time.Now()
	snap, _, err := Snapshot(dir, 0)
	took := time.Since(start)
	if err != nil {
		t.Fatal(err)
	}
	Discard(snap)
	t.Logf("estimated %v to copy %d bytes; the copy took %v", need, stats.Bytes, took)
	if need > 100*took+time.Second || took > 100*need+time.Second {
		t.Fatalf("estimated %v for a copy that took %v", need, took)
	}

	cloning(t, true)
	need, stats, err = EstimateSnapshot(dir)
	if err != nil || need != 0 || stats.Cloned != stats.Files || stats.Bytes != bytes {
		t.Fatalf("where files are cloned: %v for %+v, %v", need, stats, err)
	}
	if left, _ := filepath.Glob(dir + ".*"); len(left) != 0 {
		t.Fatalf("an estimate left %v", left)
	}
	if err := sameTree(tree(t, dir), tree(t, dir)); err != nil {
		t.Fatal(err)
	}

	empty := filepath.Join(t.TempDir(), "empty")
	if err := os.Mkdir(empty, 0700); err != nil {
		t.Fatal(err)
	}
	if need, stats, err := EstimateSnapshot(empty); err != nil || need != 0 || stats.Files != 0 {
		t.Fatalf("an empty store: %v, %+v, %v", need, stats, err)
	}
	if _, _, err := EstimateSnapshot(filepath.Join(empty, "missing")); err == nil {
		t.Fatal("a store that is not there was estimated")
	}
}

// How many rounds a node makes follows what a snapshot costs the giver.
// Where it clones, a snapshot is nearly free and further rounds leave less
// for the view change. Where it copies, each round closes the giver's
// database for as long as the copy takes, and one round is all, however much
// has changed. A configured number of rounds is kept either way.
func TestRoundsFollowTheCostOfASnapshot(t *testing.T) {
	for _, tc := range []struct {
		name   string
		clones bool
		cfg    PrecopyConfig
		want   int
	}{
		{"the giver clones", true, PrecopyConfig{Settle: 1}, 3},
		{"the giver copies", false, PrecopyConfig{Settle: 1}, 1},
		{"the giver copies and two rounds are asked for", false, PrecopyConfig{Rounds: 2, Settle: 1}, 2},
		{"the giver clones and one round is asked for", true, PrecopyConfig{Rounds: 1, Settle: 1}, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cloning(t, tc.clones)
			g, c := startNode(t, "giver"), startNode(t, "joiner")
			fill(t, g.dir, 2, 128<<10, 81)
			// Every snapshot is followed by more writes: no round settles.
			made := g.serve(t, func(k int) {
				rewrite(t, filepath.Join(g.dir, "file-0.db"), 0, noise(32<<10, uint64(90+k)))
			})
			stats, err := c.taker().Precopy(t.Context(), []Giver{g.giver()}, tc.cfg)
			if err != nil {
				t.Fatal(err)
			}
			if len(stats.Rounds) != tc.want || int(made.Load()) != tc.want {
				t.Fatalf("%d rounds, %d snapshots; want %d", len(stats.Rounds), made.Load(), tc.want)
			}
			if first := stats.Rounds[0].Snapshot; (first.Cloned == first.Files) != tc.clones {
				t.Fatalf("the first snapshot: %+v", first)
			}
		})
	}
}

// An RMember stops its heartbeats when ten of its grants or upcalls have not
// been taken. While a data plane's database is closed for a snapshot it
// takes none, so they are held for it: the member can go on publishing for
// as long as that lasts, and the data plane gets them all afterwards.
func TestHoldUpcallsKeepsTheMemberPublishing(t *testing.T) {
	m := &tube.RMember{
		OperatingLeaseRenewCh:    make(chan tube.OperatingLeaseRenewal, 10),
		UpcallMembershipChangeCh: make(chan *tube.PingReply, 10),
	}
	publish := func(n int) (blocked bool) {
		for i := range n {
			select {
			case m.OperatingLeaseRenewCh <- tube.OperatingLeaseRenewal{Vers: tube.RMVersionTuple{LeaseUpdateCounter: int64(i)}}:
			case <-time.After(2 * time.Second):
				return true
			}
			select {
			case m.UpcallMembershipChangeCh <- &tube.PingReply{CallFrom: fmt.Sprint(i)}:
			case <-time.After(2 * time.Second):
				return true
			}
		}
		return false
	}
	release := HoldUpcalls(m)
	if publish(200) {
		t.Fatal("the member blocked while its upcalls were held")
	}
	held := release()
	if again := release(); len(again.Grants) != len(held.Grants) {
		t.Fatal("a second release lost what was held")
	}
	// What the holder had not yet taken is still in the channels, for the
	// data plane to take as it always does. Nothing is lost and nothing is
	// out of order.
	grants, rosters := held.Grants, held.Rosters
	for len(m.OperatingLeaseRenewCh) > 0 {
		grants = append(grants, <-m.OperatingLeaseRenewCh)
	}
	for len(m.UpcallMembershipChangeCh) > 0 {
		rosters = append(rosters, <-m.UpcallMembershipChangeCh)
	}
	if len(grants) != 200 || len(rosters) != 200 {
		t.Fatalf("%d grants and %d upcalls of 200 each; %d and %d were held", len(grants), len(rosters), len(held.Grants), len(held.Rosters))
	}
	if len(held.Grants) < 180 || len(held.Rosters) < 180 {
		t.Fatalf("only %d grants and %d upcalls were held", len(held.Grants), len(held.Rosters))
	}
	for i := range 200 {
		if grants[i].Vers.LeaseUpdateCounter != int64(i) || rosters[i].CallFrom != fmt.Sprint(i) {
			t.Fatalf("out of order at %d", i)
		}
	}
	// Released, the channels are the data plane's again: nothing takes
	// from them behind its back.
	if publish(10) {
		t.Fatal("the member blocked on empty channels")
	}
	if len(m.OperatingLeaseRenewCh) != 10 || len(m.UpcallMembershipChangeCh) != 10 {
		t.Fatalf("after the release something took %d grants and %d upcalls", 10-len(m.OperatingLeaseRenewCh), 10-len(m.UpcallMembershipChangeCh))
	}
}
