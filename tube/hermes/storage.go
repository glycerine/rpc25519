// YogaDB stores the latest accepted state of each register.
// A durable acceptance can serve as a sealed donor after its incarnation dies.
package hermes

import (
	"bytes"
	"crypto/sha256"
	"encoding/gob"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"github.com/glycerine/greenpack/msgp"
	"github.com/glycerine/rpc25519/tube"
	"github.com/glycerine/rpc25519/tube/storesync"
	"github.com/glycerine/vfs"
	"github.com/glycerine/yogadb"
)

type diskView struct {
	Cluster, Tablespace, Owner string
	Roster                     Roster
	// Joined records incarnations that opened this store and never installed
	// a view. A crash can occur between Tube publication and local installation.
	Joined []string
}

type replicaStore struct {
	db   *yogadb.FlexDB
	lock io.Closer
	view diskView
	// path is the database directory; noDisk says there is none, and the
	// database lives in a filesystem in memory.
	path   string
	noDisk bool
	// lastInstall counts the keys the last install wrote and removed.
	lastInstall installStats
	// frozen says the database is in YogaDB's snapshot mode, for a pre-copy
	// that this replica is giving (precopy.go). Its files then hold an
	// earlier moment and what was written since is in a log beside them, so
	// the directory is not to be pushed as the store, and the handle stays
	// open until the mode has been left.
	frozen bool
}

type installStats struct{ written, removed int }

// lockName is the file in a store directory that says the directory is a
// Hermes store, and that the replica which has the store open holds a lock
// on. Every replica has its own: it is not pushed with the directory
// (storesync.PushStore), and a replica that is given a directory puts its
// own there (markStore).
const lockName = "hermes.lock"

// markStore makes dir, a directory that this replica was given, a Hermes
// store directory: it creates the lock file there, which the push left out.
func markStore(dir string) error {
	f, err := os.OpenFile(filepath.Join(dir, lockName), os.O_CREATE|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	return f.Close()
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

func dataPath(m *tube.RMember) (string, error) {
	return storePath(m.TableSpace, m.Cfg, m.TubeClient().GetKVStorePath())
}

// storePath is where the node configured by cfg keeps the Hermes store of
// tableSpace; tubePath is its Tube store, which it must not overlap.
func storePath(tableSpace string, cfg *tube.TubeConfig, tubePath string) (string, error) {
	name := fmt.Sprintf("hermes-%x.yogadb", sha256.Sum256([]byte(tableSpace)))
	if cfg.NoDisk {
		return name, nil // Each YogaDB handle gets its own in-memory filesystem.
	}
	path := os.Getenv("HERMES_DATA_DIR")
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
		return "", fmt.Errorf("Hermes database %q overlaps Tube database %q", dir, raft)
	}
	return dir, nil
}

// Keep ordinary keys readable. A key too long for a YogaDB row, once the
// one-byte row namespace is added, is stored under its hash; the metadata row
// carries the full key.
func diskKey(key string) string {
	if len(key) <= yogadb.MaxKeySize-10 {
		return "k" + key
	}
	sum := sha256.Sum256([]byte(key))
	return "x" + string(sum[:])
}

// openStore runs before the replica becomes visible to any caller.
func (r *Replica) openStore(path, cluster, tablespace string, noDisk bool) (err error) {
	return r.openStoreAs(path, cluster, tablespace, noDisk, false, true)
}

// reopenStore opens, for the incarnation that already had it open, a store
// directory that may have been replaced by a copy of another member's
// (dirsync.go). Such a copy can list this incarnation in the roster of the
// view it holds: its giver installed a view that this incarnation is a
// member of. With replaced the cells are read from the new directory;
// otherwise the directory is as it was and the replica keeps its own.
// Caller holds r.mu.
func (r *Replica) reopenStore(path, cluster, tablespace string, replaced bool) error {
	cells := r.cells
	err := r.openStoreAs(path, cluster, tablespace, false, true, replaced)
	if err == nil && !replaced {
		r.cells = cells
	}
	return err
}

func (r *Replica) openStoreAs(path, cluster, tablespace string, noDisk, reopen, restore bool) (err error) {
	d := &replicaStore{view: diskView{Cluster: cluster, Tablespace: tablespace}, path: path, noDisk: noDisk}
	if !noDisk {
		if err := os.MkdirAll(path, 0700); err != nil {
			return err
		}
		dir, err := resolvedPath(path)
		if err != nil {
			return err
		}
		entries, err := os.ReadDir(dir)
		if err != nil {
			return err
		}
		if len(entries) > 0 {
			if _, err := os.Stat(filepath.Join(dir, lockName)); err != nil {
				return fmt.Errorf("directory %q already contains non-Hermes data", dir)
			}
		}
		d.lock, err = vfs.Default.Lock(filepath.Join(dir, lockName))
		if err != nil {
			return fmt.Errorf("lock Hermes database %q: %w", dir, err)
		}
	}
	defer func() {
		if err != nil {
			d.close()
		}
	}()
	d.db, err = yogadb.OpenFlexDB(path, storeConfig(noDisk))
	if err != nil {
		return err
	}
	d.db.AllowReads()
	if !noDisk {
		// A process that stopped while it was giving a pre-copy left its
		// database in snapshot mode. Nobody is going to replay that log.
		if err = leaveSnapshot(d.db, storesync.RemoveLog); err != nil {
			return fmt.Errorf("leaving the snapshot mode that an earlier pre-copy left the database in: %w", err)
		}
	}
	raw, found, _, _, err := d.db.Get("view")
	if err != nil {
		return err
	}
	if found {
		var saved diskView
		dec := gob.NewDecoder(bytes.NewReader(raw))
		var format uint8
		if err := dec.Decode(&format); err != nil {
			return err
		}
		if format != 1 {
			return fmt.Errorf("unknown Hermes disk format %d", format)
		}
		if err := dec.Decode(&saved); err != nil {
			return err
		}
		d.view = saved
		if d.view.Cluster != cluster || d.view.Tablespace != tablespace ||
			d.view.Owner != "" && d.view.Roster.Members[d.view.Owner] == "" {
			return errors.New("Hermes database has a different cluster, tablespace or invalid owner")
		}
		if !reopen && (d.view.Roster.Members[r.id] != "" || slices.Contains(d.view.Joined, r.id)) {
			return errors.New("reopening a Hermes database requires a fresh Tube incarnation")
		}
		if restore {
			if err := r.restore(d); err != nil {
				return err
			}
		}
	} else if d.db.Len() != 0 {
		return errors.New("Hermes database contains keys without an installed view")
	} else if restore {
		r.cells = make(map[string]*cell)
	}
	if !slices.Contains(d.view.Joined, r.id) {
		d.view.Joined = append(d.view.Joined, r.id)
		if err := d.db.Update(d.view.save); err != nil {
			return err
		}
	}
	r.disk = d
	return nil
}

func (r *Replica) restore(d *replicaStore) error {
	r.cells = make(map[string]*cell)
	return d.db.View(func(tx *yogadb.ReadOnlyTx) error {
		var scanErr error
		tx.AscendRange("s", "t", func(row string, buf []byte, _ uint64, _ yogadb.HLC) bool {
			var reader msgp.NilBitsStack
			key, buf, err := reader.ReadStringBytes(buf)
			if err != nil || row != "s"+diskKey(key) {
				scanErr = fmt.Errorf("invalid Hermes metadata key at %q", row)
				return false
			}
			state := &r.cell(key).state
			tail, err := state.UnmarshalMsg(buf)
			if err != nil || len(tail) != 0 || !state.validFor(key) {
				scanErr = fmt.Errorf("invalid Hermes metadata at %q", row)
				return false
			}
			return true
		})
		if scanErr != nil {
			return scanErr
		}
		for key, c := range r.cells {
			v := c.state.Value
			buf, found, typ, _, err := tx.Get("v" + diskKey(key))
			if err != nil {
				return err
			}
			if found != (v != nil) || found && (v.Key != key || v.Vtyp != typ) {
				return fmt.Errorf("Hermes value and metadata disagree for key %q", key)
			}
			if found {
				v.Value = buf
			}
			r.clock = max(r.clock, c.state.Clock)
		}
		return nil
	})
}

func (d *replicaStore) close() {
	d.detach()
}

func (d *replicaStore) read(key string, current *Value) (*Value, error) {
	b, found, typ, _, err := d.db.Get("v" + diskKey(key))
	if err != nil {
		return nil, err
	}
	if found != (current != nil) {
		return nil, fmt.Errorf("Hermes value and history disagree for key %q", key)
	}
	if !found {
		return nil, nil
	}
	return &Value{Key: key, Value: b, Hlc: current.Hlc, Vtyp: typ}, nil
}

// The replica mutex orders each durable acceptance before any INV, ACK,
// validation or client receipt for the accepted candidate.
func (r *Replica) persist(key string, state *KeyState) bool {
	if r.disk == nil {
		return true
	}
	if r.disk.db == nil {
		r.failStore(errors.New("the store is closed for a directory copy"))
		return false
	}
	err := r.disk.db.Update(func(tx *yogadb.WriteTx) error {
		return writeCell(tx, key, state)
	})
	if err != nil {
		r.failStore(err)
	}
	return err == nil
}

func (r *Replica) failStore(err error) {
	r.storeErr = fmt.Errorf("Hermes storage: %w", err)
	close(r.failed)
	r.notify()
}

func (r *Replica) stop() {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.stopped {
		return
	}
	r.stopped = true
	if r.disk != nil {
		r.disk.close()
	}
	r.notify()
}

// The value bytes and Vtyp live in YogaDB's native value row. The second
// row carries the Hermes timestamps and the result of the current proposal.
func writeMetadata(tx *yogadb.WriteTx, key string, state *KeyState) error {
	meta := *state
	if v := meta.Value; v != nil {
		meta.Value = &Value{Key: key, Vtyp: v.Vtyp, Hlc: v.Hlc}
	}
	buf, err := meta.MarshalMsg(msgp.AppendString(nil, key))
	if err != nil {
		return err
	}
	_, err = tx.Put("s"+diskKey(key), buf, 0)
	return err
}

func writeCell(tx *yogadb.WriteTx, key string, state *KeyState) error {
	if state == nil {
		if err := tx.Delete("s" + diskKey(key)); err != nil {
			return err
		}
	} else if err := writeMetadata(tx, key, state); err != nil {
		return err
	}
	row := "v" + diskKey(key)
	if state == nil || state.Value == nil {
		return tx.Delete(row)
	}
	_, err := tx.Put(row, state.Value.Value, state.Value.Vtyp)
	return err
}

func (view diskView) save(tx *yogadb.WriteTx) error {
	var buf bytes.Buffer
	enc := gob.NewEncoder(&buf)
	if err := enc.Encode(uint8(1)); err != nil {
		return err
	}
	if err := enc.Encode(view); err != nil {
		return err
	}
	_, err := tx.Put("view", buf.Bytes(), 0)
	return err
}

// sameState reports whether two accepted states are the same on disk.
func sameState(a, b *KeyState) bool {
	return a.Revision == b.Revision && a.ID == b.ID && a.Clock == b.Clock &&
		a.Reply.Swapped == b.Reply.Swapped && sameValue(a.Value, b.Value) && sameValue(a.Reply.Before, b.Reply.Before)
}

func sameValue(a, b *Value) bool {
	if a == nil || b == nil {
		return a == b
	}
	return a.Key == b.Key && a.Hlc == b.Hlc && a.Vtyp == b.Vtyp && bytes.Equal(a.Value, b.Value)
}

// install atomically makes the store hold next, under the identity that can
// vouch for it. old is what the store holds now, so only the keys whose
// state differs are written: a view change among replicas that hold the
// previous view touches the few keys they disagreed on, not every key.
// Ordinary deletes here are rollbackable in YogaDB.
func (d *replicaStore) install(owner string, roster Roster, old, next map[string]*cell) error {
	view := d.view
	view.Owner, view.Roster, view.Joined = owner, roster, nil
	var stats installStats
	err := d.db.Update(func(tx *yogadb.WriteTx) error {
		stats = installStats{}
		for key, c := range old {
			if next[key] == nil && c.state.Revision != 0 {
				if err := writeCell(tx, key, nil); err != nil {
					return err
				}
				stats.removed++
			}
		}
		for key, c := range next {
			if was := old[key]; was != nil && was.state.Revision != 0 && sameState(&was.state, &c.state) {
				continue
			}
			if err := writeCell(tx, key, &c.state); err != nil {
				return err
			}
			stats.written++
		}
		return view.save(tx)
	})
	if err == nil {
		d.view = view
		d.lastInstall = stats
	}
	return err
}
