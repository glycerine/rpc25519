package hermes

import (
	"bytes"
	"context"
	"encoding/gob"
	"encoding/json"
	"errors"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/glycerine/rpc25519/tube"
	"github.com/glycerine/vfs"
	"github.com/glycerine/vfs/errorfs"
	"github.com/glycerine/yogadb"
)

func diskReplica(t *testing.T, dir, id string, now *time.Time) *Replica {
	t.Helper()
	r, err := NewReplica(id, 0, func() time.Time { return *now })
	if err == nil {
		err = r.openStore(dir, "cluster", "table", false)
	}
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(r.stop)
	return r
}

func diskOp(t *testing.T, r *Replica, q Request) Result {
	t.Helper()
	got, done, err := r.Try(q)
	if !done && err == nil {
		r.Tick()
		got, done, err = r.Try(q)
	}
	if !done || err != nil {
		t.Fatalf("%s operation %d: done=%t err=%v", q.Key, q.ID, done, err)
	}
	return got
}

func TestYogaDBCrashRestart(t *testing.T) {
	f := newFixture(t, "old")
	source := copyRoster(f.v)
	source.View.WithinCzarVersion++
	source.Members["writer"], source.Members["other"] = "writer", "other"
	largeKey := strings.Repeat("k", yogadb.MaxKeySize)
	value := &Value{Value: bytes.Repeat([]byte{0, 255}, 1024), Vtyp: math.MaxUint64}
	put := Request{Key: largeKey, ID: 1, Kind: Put, Write: value}
	failed := Request{Key: largeKey, ID: 2, Kind: CAShlc, Expect: value}
	add := Request{Key: "", ID: 3, Kind: FetchAdd, Write: &Value{Value: []byte{5}, Vtyp: 91}}
	del := Request{Key: "gone", ID: 5, Kind: Put}
	typeOnly := Request{Key: "type", ID: 6, Kind: Put, Write: &Value{Vtyp: 16}}
	const child = "HERMES_TEST_CRASH_DIR"
	if dir := os.Getenv(child); dir != "" {
		r := diskReplica(t, filepath.Join(dir, "db"), "old", &f.now)
		r.Observe(f.v)
		if err := r.install(Checkpoint{Roster: f.v}); err != nil {
			t.Fatal("genesis", r.storeErr)
		}
		r.Renew(tube.OperatingLeaseRenewal{Vers: f.v.View, Until: f.v.View.CzarLeaseUntilTm})
		for _, q := range []Request{put, failed, add, {Key: "gone", ID: 4, Kind: Put, Write: Bytes("deleted")}, del, typeOnly} {
			diskOp(t, r, q)
		}
		original := diskOp(t, r, Request{Key: largeKey, ID: 7}).Before
		if original == nil || original.Hlc == 0 || original.Vtyp != value.Vtyp || !bytes.Equal(original.Value, value.Value) {
			t.Fatal("original disk read lost bytes, type or HLC")
		}
		buf, err := json.Marshal(original)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, "observed"), buf, 0600); err != nil {
			t.Fatal(err)
		}
		r.Observe(source)
		if err := r.install(Checkpoint{source, r.snapshot(f.v.View).Keys}); err != nil {
			t.Fatal("second view", r.storeErr)
		}
		r.Renew(tube.OperatingLeaseRenewal{Vers: source.View, Until: source.View.CzarLeaseUntilTm})
		// Die after sending the direct O3 ACK but before receiving VAL.
		m := Message{From: "writer", To: "old", Key: "pending", Kind: Invalidate, View: source.View,
			Tag: Tag{Round: 1, Origin: "writer"}, State: &KeyState{ID: 8, Clock: 123, Revision: 1, Value: &Value{Key: "pending", Value: []byte("accepted"), Hlc: 123}}}
		packetTo(t, r.Deliver(m), "other", Acknowledge)
		os.Exit(23) // bypass cleanup and YogaDB.Close
	}
	dir := t.TempDir()
	cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestYogaDBCrashRestart$")
	cmd.Env = append(os.Environ(), child+"="+dir)
	output, err := cmd.CombinedOutput()
	var exit *exec.ExitError
	if !errors.As(err, &exit) || exit.ExitCode() != 23 {
		t.Fatalf("crash child: %v\n%s", err, output)
	}
	buf, err := os.ReadFile(filepath.Join(dir, "observed"))
	if err != nil {
		t.Fatal(err)
	}
	var original Value
	if err := json.Unmarshal(buf, &original); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, "db")
	r := diskReplica(t, path, "fresh", &f.now)
	duplicate, _ := NewReplica("other-fresh", 0, time.Now)
	if err := duplicate.openStore(path, "cluster", "table", false); err == nil {
		t.Fatal("two replicas acquired the same database")
	}
	next := Roster{View: source.View, Members: map[string]string{"fresh": "member"}}
	next.View.WithinCzarVersion++
	r.Observe(next)
	store := &memoryStore{cp: Checkpoint{Roster: source}, version: 2}
	unreachable := func(context.Context, string, string, tube.RMVersionTuple) (SnapshotReply, error) {
		t.Fatal("contacted a dead member despite owning its sealed database")
		return SnapshotReply{}, ErrUnavailable
	}
	if err := r.reconcile(t.Context(), store, unreachable); err != nil || store.version != 2 {
		t.Fatal("published before the fencing deadline", err)
	}
	if _, done, err := r.Try(add); done || !errors.Is(err, ErrUnavailable) {
		t.Fatal("served from disk before activation", err)
	}
	f.now = next.View.CzarLeaseUntilTm
	if err := r.reconcile(t.Context(), store, unreachable); err != nil || store.version != 3 {
		t.Fatal("recovery failed", err)
	}
	g := next.View
	g.CzarLeaseUntilTm = f.now.Add(time.Minute)
	r.Renew(tube.OperatingLeaseRenewal{Vers: g, Until: g.CzarLeaseUntilTm})
	if got := diskOp(t, r, Request{Key: largeKey, ID: 9}).Before; !got.Equal(&original) {
		t.Fatal("restart changed the version, type or bytes")
	}
	if got := diskOp(t, r, failed); got.Swapped || !got.Before.Equal(&original) {
		t.Fatal("lost the failed CAShlc receipt", got)
	}
	requireResult(t, r, add, Result{})
	requireResult(t, r, Request{ID: 10}, Result{Before: &Value{Value: []byte{5}, Vtyp: 91}})
	requireResult(t, r, del, Result{Before: Bytes("deleted")})
	requireResult(t, r, Request{Key: "gone", ID: 11}, Result{})
	requireResult(t, r, Request{Key: "type", ID: 12}, Result{Before: &Value{Vtyp: 16}})
	requireResult(t, r, Request{Key: "pending", ID: 13}, Result{Before: &Value{Value: []byte("accepted"), Hlc: 123}})
	rewrite := Request{Key: largeKey, Kind: CAShlc, ID: 14, Expect: &original, Write: value}
	if got := diskOp(t, r, rewrite); !got.Swapped || !got.Before.Equal(&original) {
		t.Fatal("CAShlc with pre-crash HLC failed")
	}
	if got := diskOp(t, r, Request{Key: largeKey, ID: 15}).Before; got.Hlc <= original.Hlc {
		t.Fatal("recovered clock failed to advance")
	}
}

func TestYogaDBDirectories(t *testing.T) {
	base := t.TempDir()
	raft := filepath.Join(base, "tube.yogadb")
	if err := os.Mkdir(raft, 0700); err != nil {
		t.Fatal(err)
	}
	alias := filepath.Join(base, "alias")
	if err := os.Symlink(raft, alias); err != nil {
		t.Fatal(err)
	}
	for _, path := range []string{raft, base, filepath.Join(raft, "nested"), alias, filepath.Join(alias, "new", "db")} {
		if _, err := separateDataDir(path, raft); err == nil {
			t.Fatalf("accepted overlap %s", path)
		}
	}
	path := filepath.Join(base, "hermes.yogadb")
	dir, err := separateDataDir(path, raft)
	if err != nil || filepath.Base(dir) != "hermes.yogadb" {
		t.Fatal(dir, err)
	}
	r, _ := NewReplica("new", 0, time.Now)
	if err := os.WriteFile(filepath.Join(raft, "FLEXDB.MEMWAL"), []byte("tube"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := r.openStore(raft, "cluster", "table", false); err == nil {
		t.Fatal("opened another database as Hermes")
	}
	files, err := os.ReadDir(raft)
	if err != nil || len(files) != 1 {
		t.Fatal("touched another database during open", err)
	}
}

func TestYogaDBFailedAcceptance(t *testing.T) {
	for _, follower := range []bool{false, true} {
		f := newFixture(t, "a", "b")
		r := f.nodes["a"]
		fault := errors.New("value log sync failed")
		var inject bool
		fs := errorfs.Wrap(vfs.NewMem(), errorfs.InjectorFunc(func(op errorfs.Op) error {
			if inject && op.Kind == errorfs.OpFileSync && filepath.Base(op.Path) == "LARGE.VLOG" {
				return fault
			}
			return nil
		}))
		db, err := yogadb.OpenFlexDB("hermes", &yogadb.Config{FS: fs, DisableBackgroundFlush: true})
		if err != nil {
			t.Fatal(err)
		}
		db.AllowReads()
		r.disk = &replicaStore{db: db}
		t.Cleanup(r.stop)
		q := Request{Key: "key", ID: 1, Kind: Put, Write: Bytes(strings.Repeat("v", 256))}
		inject = true
		var votes []Message
		if follower {
			b := f.nodes["b"]
			b.Try(q)
			votes = r.Deliver(packetTo(t, b.Tick(), "a", Invalidate))
		} else {
			r.Try(q)
			votes = r.Tick()
		}
		inject = false
		if len(votes) > 0 || !errors.Is(r.storeErr, fault) {
			t.Fatalf("follower=%t sent %v after storage failure %v", follower, votes, r.storeErr)
		}
		if _, done, err := r.Try(q); done || !errors.Is(err, fault) {
			t.Fatal("served a failed write", err)
		}
		if db.Len() != 0 {
			t.Fatal("failed transaction left a value or history")
		}
	}
}

func TestYogaDBUninstalledWitness(t *testing.T) {
	dir := t.TempDir()
	f := newFixture(t, "old")
	old := diskReplica(t, dir, "old", &f.now)
	old.stop() // Tube published a manifest, but this member never installed it.
	fresh := diskReplica(t, dir, "fresh", &f.now)
	next := Roster{View: f.v.View, Members: map[string]string{"fresh": "member"}}
	next.View.WithinCzarVersion++
	fresh.Observe(next)
	if snap := fresh.diskWitness(f.v); !snap.Available || !snap.Uninstalled {
		t.Fatal("lost the pre-install witness", snap)
	}
	foreign := copyRoster(f.v)
	foreign.Members = map[string]string{"remote": "member"}
	if snap := fresh.diskWitness(foreign); snap.Available {
		t.Fatal("unrelated disk vouched for the source")
	}
}

func TestYogaDBReplaceHistory(t *testing.T) {
	dir := t.TempDir()
	f := newFixture(t, "local", "remote")
	r := diskReplica(t, dir, "local", &f.now)
	r.Observe(f.v)
	if err := r.install(Checkpoint{Roster: f.v}); err != nil {
		t.Fatal(err)
	}
	r.Renew(tube.OperatingLeaseRenewal{Vers: f.v.View, Until: f.v.View.CzarLeaseUntilTm})
	entry := func(id uint64, data string) LogEntry {
		return LogEntry{Request: Request{Key: "k", ID: id, Kind: Put, Write: Bytes(data)}, Hlc: tube.HLC(id)}
	}
	deliver := func(round uint64, entries ...LogEntry) {
		t.Helper()
		state := new(KeyState)
		for _, e := range entries {
			state.replayLegacy(e)
		}
		inv := Message{From: "remote", To: "local", View: f.v.View, Tag: Tag{Round: round, Origin: "remote"}, Key: "k", Kind: Invalidate, State: state}
		packetTo(t, r.Deliver(inv), "remote", Acknowledge)
	}
	first := entry(1, "first")
	deliver(1, first, entry(2, "discarded"), entry(3, "discarded tail"))
	deliver(2, first, entry(4, "winner"))
	r.stop()

	fresh := diskReplica(t, dir, "fresh", &f.now)
	c := fresh.cells["k"]
	if c == nil || c.state.Revision != 2 || c.state.ID != 4 || !c.state.Value.Equal(&Value{Key: "k", Value: []byte("winner"), Hlc: 4}) {
		t.Fatal("reopen restored a superseded history", c)
	}
	next := Roster{View: f.v.View, Members: map[string]string{"fresh": "replacement"}}
	next.View.WithinCzarVersion++
	fresh.Observe(next)
	if err := fresh.reconcile(t.Context(), &memoryStore{}, nil); err == nil || fresh.storeErr == nil {
		t.Fatal("empty Tube store overwrote an installed disk")
	}
}

func TestBoundedStateAndExpiredAttempt(t *testing.T) {
	f := newFixture(t, "a")
	r := f.nodes["a"]
	if err := r.openStore("test", "cluster", "table", true); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(r.stop)
	if err := r.disk.install(r.id, f.v, nil, r.cells); err != nil {
		t.Fatal(err)
	}
	const key = "hot"
	base := uint64(0)
	first := Request{ID: 1, Key: key, Kind: FetchAdd, Write: Bytes("\x01")}
	diskOp(t, r, first)
	encoded := func() (int, int) {
		c := r.cell(key)
		inv := r.packet(c, key, "b", Invalidate)
		b, err := inv.MarshalMsg(nil)
		if err != nil {
			t.Fatal(err)
		}
		cp := r.acceptedSnapshot()
		s, err := cp.MarshalMsg(nil)
		if err != nil {
			t.Fatal(err)
		}
		return len(b), len(s)
	}
	for i := uint64(2); i <= 4; i++ {
		diskOp(t, r, Request{Key: key, ID: i, Kind: Put, Write: Bytes("x")})
	}
	beforeINV, beforeCP := encoded()
	for i := uint64(5); i <= 1024; i++ {
		diskOp(t, r, Request{Key: key, ID: i, Kind: Put, Write: Bytes("x")})
	}
	afterINV, afterCP := encoded()
	if afterINV > beforeINV+16 || afterCP > beforeCP+16 || r.disk.db.Len() != 3 {
		t.Fatalf("after 1024 writes: INV %d -> %d, snapshot %d -> %d, rows %d", beforeINV, afterINV, beforeCP, afterCP, r.disk.db.Len())
	}
	if c := r.cell(key); len(c.answers) != 0 || len(c.pending) != 0 {
		t.Fatal("retained completed client calls")
	}
	if _, done, err := r.try(first, &base); done || !errors.Is(err, ErrOutcomeUnknown) {
		t.Fatalf("expired attempt done=%t err=%v", done, err)
	}
	requireResult(t, r, Request{Key: key, ID: 2000}, Result{Before: Bytes("x")})
	stale := Request{Key: key, ID: 1025, Kind: FetchAdd, Write: Bytes("\x01")}
	revision := uint64(1023)

	if _, done, err := r.try(stale, &revision); done || !errors.Is(err, errConflict) {
		t.Fatalf("losing attempt done=%t err=%v", done, err)
	}
}

func TestCompactLegacyDiskAndCheckpoint(t *testing.T) {
	dir := t.TempDir()
	now := time.Unix(100, 0)
	f := newFixture(t, "old")
	q := Request{Key: "hot", Kind: Put, ID: 1, Write: &Value{Value: []byte("first"), Vtyp: 19}}
	log := []LogEntry{{Request: q, Hlc: 30}, {Request: Request{Key: q.Key, ID: 2, Kind: CAS, Expect: Bytes("wrong")}}}
	var view, checkpoint bytes.Buffer
	owner := diskView{Owner: "old", Cluster: "cluster", Tablespace: "table", Roster: f.v}
	if err := gob.NewEncoder(&view).Encode(owner); err != nil {
		t.Fatal(err)
	}
	enc := gob.NewEncoder(&checkpoint)
	if err := enc.Encode(uint8(1)); err != nil {
		t.Fatal(err)
	}
	if err := enc.Encode(struct {
		Roster Roster
		Keys   map[string][]LogEntry
	}{f.v, map[string][]LogEntry{q.Key: log}}); err != nil {
		t.Fatal(err)
	}
	cp, err := decodeCheckpoint(checkpoint.Bytes())
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "hermes.lock"), nil, 0600); err != nil {
		t.Fatal(err)
	}
	db, err := yogadb.OpenFlexDB(dir, nil)
	if err != nil {
		t.Fatal(err)
	}
	db.AllowReads()
	err = db.Update(func(tx *yogadb.WriteTx) error {
		for i, e := range log {
			raw, err := e.MarshalMsg(nil)
			if err != nil {
				return err
			}
			if _, err = tx.Put(historyKey(q.Key, i), raw, 0); err != nil {
				return err
			}
		}
		if _, err := tx.Put("v"+diskKey(q.Key), q.Write.Value, q.Write.Vtyp); err != nil {
			return err
		}
		_, err := tx.Put("view", view.Bytes(), 0)
		return err
	})
	db.Close()
	if err != nil {
		t.Fatal(err)
	}
	check := func(id string) {
		r := diskReplica(t, dir, id, &now)
		defer r.stop()
		got, want := r.cells[q.Key].state, cp.Keys[q.Key]
		if got.Revision != 2 || got.ID != 2 || got.Clock != 30 || !got.Value.Equal(want.Value) || !got.Reply.Before.Equal(want.Reply.Before) || got.Reply.Swapped {
			t.Fatalf("migrated state %+v", got)
		}
		if r.disk.db.Len() != 3 {
			t.Fatalf("legacy rows remain: %d", r.disk.db.Len())
		}
		_, found, _, _, err := r.disk.db.Get(historyKey(q.Key, 0))
		if err != nil || found {
			t.Fatal("retained history row", err)
		}
	}
	check("fresh")
	check("next")
}
