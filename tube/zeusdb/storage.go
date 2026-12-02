// YogaDB atomically installs each transaction with its durable replay slot.
package zeusdb

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/gob"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/glycerine/rpc25519/tube"
	"github.com/glycerine/rpc25519/tube/storesync"
	"github.com/glycerine/vfs"
	"github.com/glycerine/yogadb"
	"maps"
)

type diskView struct {
	Cluster, Tablespace, Owner string
	Roster                     Roster
	// Joined records incarnations that opened this store and never installed
	// a view. A crash can occur between Tube publication and local installation.
	Joined []string
}

type replicaStore struct {
	clock tube.HLC
	db    *yogadb.FlexDB
	lock  io.Closer
	view  diskView
	// path is the database directory; noDisk says there is none, and the
	// database lives in a filesystem in memory.
	path   string
	noDisk bool
	// Counters for tests and diagnostics. Each committed write transaction
	// is at least one synchronous flush of the YogaDB log.
	syncs       int
	syncTime    time.Duration
	lastInstall installStats
	// retired names journal rows whose slots have been validated. They are
	// deleted with the next write, or by flushRetired when there is none.
	retired []retiredRows
	// frozen says the database is in YogaDB's snapshot mode, for a pre-copy
	// that this replica is giving (precopy.go). Its files then hold an
	// earlier moment and what was written since is in a log beside them, so
	// the directory is not to be pushed as the store, and the handle stays
	// open until the mode has been left.
	frozen bool
}

// retiredRows is the journal of one origin for sequences in (lo, hi].
type retiredRows struct {
	origin string
	lo, hi uint64
}

// installStats says what the last install did to the record rows.
type installStats struct{ kept, written, removed int }

// lockName is the file in a store directory that says the directory is a
// ZeusDB store, and that the replica which has the store open holds a lock
// on. Every replica has its own: it is not pushed with the directory
// (storesync.PushStore), and a replica that is given a directory puts its
// own there (markStore).
const lockName = "zeusdb.lock"

// markStore makes dir, a directory that this replica was given, a ZeusDB
// store directory: it creates the lock file there, which the push left out.
func markStore(dir string) error {
	f, err := os.OpenFile(filepath.Join(dir, lockName), os.O_CREATE|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	return f.Close()
}

// update runs one write transaction and counts it when it commits.
func (d *replicaStore) update(fn func(tx *yogadb.WriteTx) error) error {
	if d.db == nil {
		return errors.New("ZeusDB store is closed for a directory copy")
	}
	start := time.Now()
	err := d.db.Update(fn)
	if err == nil {
		d.syncs++
		d.syncTime += time.Since(start)
	}
	return err
}

func dataPath(m *tube.RMember) (string, error) {
	return storePath(m.TableSpace, m.Cfg, m.TubeClient().GetKVStorePath())
}

// storePath is where the node configured by cfg keeps the ZeusDB store of
// tableSpace; tubePath is its Tube store, which it must not overlap.
func storePath(tableSpace string, cfg *tube.TubeConfig, tubePath string) (string, error) {
	name := fmt.Sprintf("zeusdb-%x.yogadb", sha256.Sum256([]byte(tableSpace)))
	if cfg.NoDisk {
		return name, nil // Each YogaDB handle gets its own in-memory filesystem.
	}
	path := os.Getenv("ZEUSDB_DATA_DIR")
	if path == "" {
		base := cfg.DataDir
		if base == "" {
			dir, err := tube.GetServerDataDir()
			if err != nil {
				return "", err
			}
			base = filepath.Join(dir, cfg.ClusterID)
		}
		path = filepath.Join(base, name)
	}
	return separateDataDir(path, tubePath)
}

// Resolve existing symlinks even when the database directory is still absent.
func resolvedPath(path string) (string, error) {
	abs, err := filepath.Abs(path)
	if err != nil {
		return "", err
	}
	real, err := filepath.EvalSymlinks(abs)
	if !errors.Is(err, os.ErrNotExist) {
		return real, err
	}
	if _, err := os.Lstat(abs); !errors.Is(err, os.ErrNotExist) {
		return "", fmt.Errorf("cannot resolve database directory %q", abs)
	}
	parent, err := resolvedPath(filepath.Dir(abs))
	if err != nil {
		return "", err
	}
	return filepath.Join(parent, filepath.Base(abs)), nil
}

func separateDataDir(path, tubePath string) (string, error) {
	dir, err := resolvedPath(path)
	if err != nil {
		return "", err
	}
	raft, err := resolvedPath(tubePath)
	if err != nil {
		return "", err
	}
	inside := func(parent, child string) bool {
		rel, err := filepath.Rel(parent, child)
		return err == nil && rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator))
	}
	if inside(dir, raft) || inside(raft, dir) {
		return "", fmt.Errorf("ZeusDB database %q overlaps Tube database %q", dir, raft)
	}
	return dir, nil
}

func storeConfig(noDisk bool) *yogadb.Config {
	return &yogadb.Config{NoDisk: noDisk, DisableBackgroundFlush: noDisk, AutoVacuumPct: 0.2}
}

// onDisk reports whether the store is a directory that can be copied.
func (d *replicaStore) onDisk() bool { return !d.noDisk }

// suspend closes the database and keeps the lock, so that the directory is
// a complete and still image that nobody else opens. resume opens it again.
func (d *replicaStore) suspend() {
	if d.db != nil {
		d.db.Close()
		d.db = nil
	}
}

func (d *replicaStore) resume() error {
	if d.db != nil {
		return nil
	}
	db, err := yogadb.OpenFlexDB(d.path, storeConfig(d.noDisk))
	if err != nil {
		return err
	}
	db.AllowReads()
	d.db = db
	return nil
}

// leaveSnapshot takes db out of YogaDB's snapshot mode if it is in it, and
// gives keep the log of what was written in that mode: files, in the order
// to replay them, that are keep's from then on. A database that is in no
// snapshot is left as it is.
func leaveSnapshot(db *yogadb.FlexDB, keep func(log []string) error) error {
	log, err := db.EndSnapshot()
	switch {
	case errors.Is(err, yogadb.ErrNoSnapshot), errors.Is(err, fs.ErrNotExist):
		// In no snapshot. The second is what YogaDB says of the last one once
		// its log has been taken away, which is what keep does.
		return nil
	case err != nil:
		return err
	}
	err = keep(log)
	// YogaDB made a directory for the log inside the database's own. Empty,
	// it is of no use to either; while a file is left in it, it stays.
	for _, p := range log {
		os.Remove(filepath.Dir(p))
	}
	return err
}

// detach closes the database and gives up the lock, so that the directory
// can be replaced. The store is opened afresh afterwards (reopenStore).
func (d *replicaStore) detach() {
	d.suspend()
	if d.lock != nil {
		d.lock.Close()
		d.lock = nil
	}
}

func openStore(id, path, cluster, tablespace string, noDisk bool) (store *replicaStore, err error) {
	return openStoreAs(id, path, cluster, tablespace, noDisk, false)
}

// reopenStore opens, for the incarnation that already had it open, a store
// directory that may have been replaced by a copy of another member's. Such
// a copy can list this incarnation in the roster of the view it holds: its
// giver installed a view that this incarnation is a member of.
func reopenStore(id, path, cluster, tablespace string) (*replicaStore, error) {
	return openStoreAs(id, path, cluster, tablespace, false, true)
}

func openStoreAs(id, path, cluster, tablespace string, noDisk, reopen bool) (store *replicaStore, err error) {
	d := &replicaStore{view: diskView{Cluster: cluster, Tablespace: tablespace}, path: path, noDisk: noDisk}
	if !noDisk {
		if err := os.MkdirAll(path, 0700); err != nil {
			return nil, err
		}
		dir, err := resolvedPath(path)
		if err != nil {
			return nil, err
		}
		entries, err := os.ReadDir(dir)
		if err != nil {
			return nil, err
		}
		if len(entries) > 0 {
			if _, err := os.Stat(filepath.Join(dir, lockName)); err != nil {
				return nil, fmt.Errorf("directory %q already contains non-ZeusDB data", dir)
			}
		}
		d.lock, err = vfs.Default.Lock(filepath.Join(dir, lockName))
		if err != nil {
			return nil, fmt.Errorf("lock ZeusDB database %q: %w", dir, err)
		}
	}
	defer func() {
		if err != nil {
			d.close()
		}
	}()
	d.db, err = yogadb.OpenFlexDB(path, storeConfig(noDisk))
	if err != nil {
		return nil, err
	}
	d.db.AllowReads()
	if !noDisk {
		// A process that stopped while it was giving a pre-copy left its
		// database in snapshot mode. Nobody is going to replay that log.
		if err = leaveSnapshot(d.db, storesync.RemoveLog); err != nil {
			return nil, fmt.Errorf("leaving the snapshot mode that an earlier pre-copy left the database in: %w", err)
		}
	}
	raw, found, _, _, err := d.db.Get("view")
	if err != nil {
		return nil, err
	}
	if found {
		if err = decode(raw, &d.view); err != nil {
			return nil, err
		}
		if d.view.Cluster != cluster || d.view.Tablespace != tablespace || d.view.Owner != "" && d.view.Roster.Members[d.view.Owner] == "" {
			return nil, errors.New("invalid ZeusDB database identity")
		}
		if !reopen && (d.view.Roster.Members[id] != "" || slices.Contains(d.view.Joined, id)) {
			return nil, errors.New("ZeusDB restart needs a new Tube incarnation")
		}
	} else if d.db.Len() != 0 {
		return nil, errors.New("ZeusDB header missing")
	}
	raw, found, _, _, err = d.db.Get("clock")
	if err != nil {
		return nil, err
	}
	if found {
		if len(raw) != 8 {
			return nil, errors.New("invalid ZeusDB clock")
		}
		d.clock = tube.HLC(binary.BigEndian.Uint64(raw))
	}
	if !slices.Contains(d.view.Joined, id) {
		d.view.Joined = append(d.view.Joined, id)
		if err = d.update(func(tx *yogadb.WriteTx) error { return putEncoded(tx, "view", d.view) }); err != nil {
			return nil, err
		}
	}
	return d, nil
}
func encode(x any) ([]byte, error) {
	var b bytes.Buffer
	err := gob.NewEncoder(&b).Encode(x)
	return b.Bytes(), err
}
func decode(b []byte, x any) error { return gob.NewDecoder(bytes.NewReader(b)).Decode(x) }
func putEncoded(tx *yogadb.WriteTx, k string, x any) error {
	b, err := encode(x)
	if err != nil {
		return err
	}
	_, err = tx.Put(k, b, 0)
	return err
}
func (d *replicaStore) close() {
	d.detach()
}
func slotKey(o string, j uint64) string {
	return "j" + o + string(binary.BigEndian.AppendUint64(nil, j))
}

// encodeJournal is the journal row of a slot: its generation, its clock and
// the keys it touched. The values are not repeated. They are in the record
// rows that the same transaction writes, and YogaDB flushes its value log
// for every large value, so a copy here would cost a flush per slot. A small
// row stays inline.
func encodeJournal(s Slot) []byte {
	b := binary.AppendUvarint(nil, s.Generation)
	b = binary.AppendUvarint(b, uint64(s.Clock))
	b = binary.AppendUvarint(b, uint64(len(s.Patch)))
	for _, c := range s.Patch {
		b = binary.AppendUvarint(b, uint64(len(c.Key)))
		b = append(b, c.Key...)
	}
	return b
}

// decodeJournal reads a journal row back as a slot whose patch names its
// keys. snapshot fills in the values.
func decodeJournal(row string, b []byte) (Slot, error) {
	bad := errors.New("invalid ZeusDB journal row")
	if len(row) < 1+8 {
		return Slot{}, bad
	}
	s := Slot{Origin: row[1 : len(row)-8], Seq: binary.BigEndian.Uint64([]byte(row[len(row)-8:]))}
	next := func() (uint64, bool) {
		v, n := binary.Uvarint(b)
		if n <= 0 {
			return 0, false
		}
		b = b[n:]
		return v, true
	}
	generation, ok1 := next()
	clock, ok2 := next()
	count, ok3 := next()
	if !ok1 || !ok2 || !ok3 || clock > math.MaxInt64 || count > uint64(len(b)) {
		return Slot{}, bad
	}
	s.Generation, s.Clock = generation, tube.HLC(clock)
	s.Patch = make([]Change, 0, count)
	for range count {
		size, ok := next()
		if !ok || size > uint64(len(b)) {
			return Slot{}, bad
		}
		s.Patch = append(s.Patch, Change{Key: string(b[:size])})
		b = b[size:]
	}
	if len(b) != 0 {
		return Slot{}, bad
	}
	return s, nil
}

// getValue reads one record row.
func getValue(tx *yogadb.ReadOnlyTx, key string) (*Value, error) {
	b, found, vtyp, _, err := tx.Get("k" + key)
	if err != nil || !found {
		return nil, err
	}
	if len(b) < 8 {
		return nil, fmt.Errorf("missing HLC in ZeusDB record %q", key)
	}
	return &Value{Key: key, Val: bytes.Clone(b[8:]), Hlc: tube.HLC(binary.BigEndian.Uint64(b)), Vtyp: vtyp}, nil
}

// The row key and native Vtyp hold two fields of Value. YogaDB assigns its
// own local HLC on Put, so encode the owner's HLC alongside the payload.
func putValue(tx *yogadb.WriteTx, key string, v *Value) error {
	if v.Key != key {
		return fmt.Errorf("ZeusDB record key %q differs from row key %q", v.Key, key)
	}
	buf := make([]byte, 8, 8+len(v.Val))
	binary.BigEndian.PutUint64(buf, uint64(v.Hlc))
	_, err := tx.Put("k"+key, append(buf, v.Val...), v.Vtyp)
	return err
}

func putClock(tx *yogadb.WriteTx, clock tube.HLC) error {
	_, err := tx.Put("clock", binary.BigEndian.AppendUint64(nil, uint64(clock)), 0)
	return err
}

// accept installs slots, in the order given, in one transaction: either
// every one of them is durable afterwards or none is. Journal rows retired
// since the last write are deleted in the same transaction.
func (d *replicaStore) accept(slots ...Slot) error {
	if len(slots) == 0 {
		return nil
	}
	clock := d.clock
	err := d.update(func(tx *yogadb.WriteTx) error {
		if err := d.dropRetired(tx); err != nil {
			return err
		}
		for _, s := range slots {
			for _, c := range s.Patch {
				if c.Value == nil {
					if err := tx.Delete("k" + c.Key); err != nil {
						return err
					}
				} else if err := putValue(tx, c.Key, c.Value); err != nil {
					return err
				}
			}
			clock = max(clock, s.Clock)
			if _, err := tx.Put(slotKey(s.Origin, s.Seq), encodeJournal(s), 0); err != nil {
				return err
			}
			if _, err := tx.Put("p"+s.Origin, binary.BigEndian.AppendUint64(nil, s.Seq), 0); err != nil {
				return err
			}
		}
		if clock > d.clock {
			return putClock(tx, clock)
		}
		return nil
	})
	if err == nil {
		d.clock = clock
		d.retired = d.retired[:0]
	}
	return err
}

// retire records that the slots of origin in (lo, hi] are validated. Their
// journal rows are not needed again: recovery replays a journal slot only
// above the baseline's prefix, and a validated slot is installed, and so
// below that prefix, at every member. Deleting them can therefore wait for
// the next transaction instead of costing a synchronous one of its own.
func (d *replicaStore) retire(origin string, lo, hi uint64) {
	d.retired = append(d.retired, retiredRows{origin, lo, hi})
}

func (d *replicaStore) dropRetired(tx *yogadb.WriteTx) error {
	for _, r := range d.retired {
		for i := r.lo; i < r.hi; {
			i++
			if err := tx.Delete(slotKey(r.origin, i)); err != nil {
				return err
			}
		}
	}
	return nil
}

// flushRetired deletes retired journal rows when no write has come along to
// carry them. The service calls it from its repair tick.
func (d *replicaStore) flushRetired() error {
	if len(d.retired) == 0 {
		return nil
	}
	err := d.update(d.dropRetired)
	if err == nil {
		d.retired = d.retired[:0]
	}
	return err
}

// validate deletes journal rows at once. The machine uses retire instead.
func (d *replicaStore) validate(origin string, lo, hi uint64) error {
	return d.update(func(tx *yogadb.WriteTx) error {
		for i := lo; i < hi; {
			i++
			if err := tx.Delete(slotKey(origin, i)); err != nil {
				return err
			}
		}
		return nil
	})
}

// Snapshot is the sealed image of the view a store last installed.
type Snapshot struct {
	Keys    map[string]*Value // every record; nil in a report
	Seen    map[string]uint64 // last accepted sequence of each origin
	Pending []Slot            // accepted slots not yet validated here
	Clock   tube.HLC
}

// snapshot reads the sealed disk. A report (not full) is what recovery asks
// of every member: per-origin prefixes, pending slots, clock. A full
// snapshot adds every record, for a process that has to rebuild its
// in-memory image from a store it did not write itself.
func (d *replicaStore) snapshot(full bool) (Snapshot, error) {
	snap := Snapshot{Clock: d.clock, Seen: map[string]uint64{}}
	if full {
		snap.Keys = map[string]*Value{}
	}
	err := d.db.View(func(tx *yogadb.ReadOnlyTx) error {
		var scanErr error
		tx.AscendRange("j", "k", func(k string, b []byte, _ uint64, _ yogadb.HLC) bool {
			var s Slot
			if s, scanErr = decodeJournal(k, b); scanErr != nil {
				return false
			}
			snap.Pending = append(snap.Pending, s)
			return true
		})
		if scanErr != nil {
			return scanErr
		}
		tx.AscendRange("p", "q", func(k string, b []byte, _ uint64, _ yogadb.HLC) bool {
			if len(b) != 8 {
				scanErr = errors.New("invalid ZeusDB watermark")
				return false
			}
			snap.Seen[k[1:]] = binary.BigEndian.Uint64(b)
			return true
		})
		// A journal row names the keys its slot touched. This store holds a
		// contiguous prefix of each origin's slots, so its current record for
		// such a key is the value after the last of them. Replaying the
		// pending slots in order with those values ends in the same store as
		// replaying the original patches.
		fill := func(record func(string) (*Value, error)) error {
			for i := range snap.Pending {
				for j := range snap.Pending[i].Patch {
					v, err := record(snap.Pending[i].Patch[j].Key)
					if err != nil {
						return err
					}
					snap.Pending[i].Patch[j].Value = v
				}
			}
			return nil
		}
		if scanErr != nil {
			return scanErr
		}
		if !full {
			return fill(func(key string) (*Value, error) { return getValue(tx, key) })
		}
		tx.AscendRange("k", "l", func(k string, b []byte, t uint64, _ yogadb.HLC) bool {
			key := k[1:]
			if len(b) < 8 {
				scanErr = fmt.Errorf("missing HLC in ZeusDB record %q", key)
				return false
			}
			version := tube.HLC(binary.BigEndian.Uint64(b))
			snap.Keys[key] = &Value{Key: key, Val: bytes.Clone(b[8:]), Hlc: version, Vtyp: t}
			return true
		})
		if scanErr != nil {
			return scanErr
		}
		return fill(func(key string) (*Value, error) { return snap.Keys[key], nil })
	})
	return snap, err
}

// advance installs the next view on top of the image this store already
// holds, as member id of roster, in one transaction: the slots that recovery
// adds to this store, then the new header. It reads and writes only those
// slots and the previous view's journal and watermarks, which go; the record
// rows it does not name are not touched, however many there are.
func (d *replicaStore) advance(id string, roster Roster, clock tube.HLC, slots []Slot) error {
	v := diskView{Cluster: d.view.Cluster, Tablespace: d.view.Tablespace, Owner: id, Roster: roster}
	clock = max(clock, d.clock)
	var stats installStats
	err := d.update(func(tx *yogadb.WriteTx) error {
		stats = installStats{}
		var stale []string
		collect := func(row string, _ []byte, _ uint64, _ yogadb.HLC) bool {
			stale = append(stale, row)
			return true
		}
		tx.AscendRange("j", "k", collect)
		tx.AscendRange("p", "q", collect)
		for _, row := range stale {
			if err := tx.Delete(row); err != nil {
				return err
			}
		}
		for _, s := range slots {
			for _, c := range s.Patch {
				if c.Value == nil {
					if err := tx.Delete("k" + c.Key); err != nil {
						return err
					}
					stats.removed++
				} else if err := putValue(tx, c.Key, c.Value); err != nil {
					return err
				} else {
					stats.written++
				}
			}
			clock = max(clock, s.Clock)
		}
		if err := putClock(tx, clock); err != nil {
			return err
		}
		return putEncoded(tx, "view", v)
	})
	if err == nil {
		d.clock = clock
		d.view = v
		d.lastInstall = stats
		d.retired = d.retired[:0] // their rows went with the journal
	}
	return err
}

// install makes the store hold exactly the checkpoint, as member id of its
// roster, in one transaction. It is for a store that cannot be advanced: a
// new member's, or one that was out of the roster while others carried on.
// A record that is already on disk with the same version, type and bytes is
// left alone, so only the difference is written. The previous view's journal
// and watermarks go.
func (d *replicaStore) install(id string, cp Checkpoint) error {
	v := diskView{Cluster: d.view.Cluster, Tablespace: d.view.Tablespace, Owner: id, Roster: cp.Roster}
	var stats installStats
	err := d.update(func(tx *yogadb.WriteTx) error {
		stats = installStats{}
		// Clear(true) changes YogaDB's rollback baseline. Individual Deletes
		// keep the old view recoverable until this transaction commits.
		var stale []string
		current := make(map[string]bool, len(cp.Keys))
		tx.Ascend("", func(row string, b []byte, vtyp uint64, _ yogadb.HLC) bool {
			switch {
			case row == "view" || row == "clock":
			case strings.HasPrefix(row, "k"):
				key := row[1:]
				want := cp.Keys[key]
				if want != nil && len(b) >= 8 && tube.HLC(binary.BigEndian.Uint64(b)) == want.Hlc &&
					vtyp == want.Vtyp && bytes.Equal(b[8:], want.Val) {
					current[key] = true
				} else if want == nil {
					stale = append(stale, row)
					stats.removed++
				}
			default:
				stale = append(stale, row)
			}
			return true
		})
		for _, row := range stale {
			if err := tx.Delete(row); err != nil {
				return err
			}
		}
		for _, k := range slices.Sorted(maps.Keys(cp.Keys)) {
			v := cp.Keys[k]
			if v == nil {
				return errors.New("invalid nil checkpoint value")
			}
			if current[k] {
				stats.kept++
				continue
			}
			if err := putValue(tx, k, v); err != nil {
				return err
			}
			stats.written++
		}
		if err := putClock(tx, cp.Clock); err != nil {
			return err
		}
		return putEncoded(tx, "view", v)
	})
	if err == nil {
		d.clock = cp.Clock
		d.view = v
		d.lastInstall = stats
		d.retired = d.retired[:0] // their rows went with the journal
	}
	return err
}
