// YogaDB stores the accepted history and materialized value of each register.
// A durable acceptance can serve as a sealed donor after its incarnation dies.
package hermes

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/gob"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"github.com/glycerine/rpc25519/tube"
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
}

func dataPath(m *tube.RMember) (string, error) {
	name := fmt.Sprintf("hermes-%x.yogadb", sha256.Sum256([]byte(m.TableSpace)))
	if m.Cfg.NoDisk {
		return name, nil // Each YogaDB handle gets its own in-memory filesystem.
	}
	path := os.Getenv("HERMES_DATA_DIR")
	if path == "" {
		base := m.Cfg.DataDir
		if base == "" {
			dir, err := tube.GetServerDataDir()
			if err != nil {
				return "", err
			}
			base = filepath.Join(dir, m.Cfg.ClusterID)
		}
		path = filepath.Join(base, name)
	}
	return separateDataDir(path, m.TubeClient().GetKVStorePath())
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

// Leave room for both namespaces and the eight-byte history position. Keep
// ordinary keys readable and retain arbitrarily long Hermes keys in LogEntry.
func diskKey(key string) string {
	if len(key) <= yogadb.MaxKeySize-10 {
		return "k" + key
	}
	sum := sha256.Sum256([]byte(key))
	return "x" + string(sum[:])
}

func historyKey(key string, pos int) string {
	return "h" + diskKey(key) + string(binary.BigEndian.AppendUint64(nil, uint64(pos)))
}

// openStore runs before the replica becomes visible to any caller.
func (r *Replica) openStore(path, cluster, tablespace string, noDisk bool) (err error) {
	d := &replicaStore{view: diskView{Cluster: cluster, Tablespace: tablespace}}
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
			if _, err := os.Stat(filepath.Join(dir, "hermes.lock")); err != nil {
				return fmt.Errorf("directory %q already contains non-Hermes data", dir)
			}
		}
		d.lock, err = vfs.Default.Lock(filepath.Join(dir, "hermes.lock"))
		if err != nil {
			return fmt.Errorf("lock Hermes database %q: %w", dir, err)
		}
	}
	defer func() {
		if err != nil {
			d.close()
		}
	}()
	d.db, err = yogadb.OpenFlexDB(path, &yogadb.Config{NoDisk: noDisk, DisableBackgroundFlush: noDisk})
	if err != nil {
		return err
	}
	d.db.AllowReads()
	raw, found, _, _, err := d.db.Get("view")
	if err != nil {
		return err
	}
	if found {
		var saved diskView
		if err := gob.NewDecoder(bytes.NewReader(raw)).Decode(&saved); err != nil {
			return err
		}
		d.view = saved
		if d.view.Cluster != cluster || d.view.Tablespace != tablespace ||
			d.view.Owner != "" && d.view.Roster.Members[d.view.Owner] == "" {
			return errors.New("Hermes database has a different cluster, tablespace or invalid owner")
		}
		if d.view.Roster.Members[r.id] != "" || slices.Contains(d.view.Joined, r.id) {
			return errors.New("reopening a Hermes database requires a fresh Tube incarnation")
		}
		if err := r.restore(d); err != nil {
			return err
		}
	} else if d.db.Len() != 0 {
		return errors.New("Hermes database contains keys without an installed view")
	}
	d.view.Joined = append(d.view.Joined, r.id)
	if err := d.db.Update(d.view.save); err != nil {
		return err
	}
	r.disk = d
	return nil
}

func (r *Replica) restore(d *replicaStore) error {
	r.cells = make(map[string]*cell)
	return d.db.View(func(tx *yogadb.ReadOnlyTx) error {
		var decodeErr error
		tx.AscendRange("h", "i", func(row string, buf []byte, _ uint64, _ yogadb.HLC) bool {
			var entry LogEntry
			rest, err := entry.UnmarshalMsg(buf)
			if err != nil || len(rest) != 0 {
				decodeErr = fmt.Errorf("invalid Hermes history at %q", row)
				return false
			}
			c := r.cell(entry.Request.Key)
			if row != historyKey(entry.Request.Key, len(c.log)) {
				decodeErr = fmt.Errorf("missing or misplaced Hermes history at %q", row)
				return false
			}
			c.log = append(c.log, entry)
			r.replay(c, entry)
			return true
		})
		if decodeErr != nil {
			return decodeErr
		}
		for key, c := range r.cells {
			buf, found, typ, _, err := tx.Get("v" + diskKey(key))
			if err != nil {
				return err
			}
			if found != (c.value != nil) || found && (c.value.Vtyp != typ || !bytes.Equal(c.value.Value, buf)) {
				return fmt.Errorf("Hermes value and history disagree for key %q", key)
			}
		}
		return nil
	})
}

func (d *replicaStore) close() {
	if d.db != nil {
		d.db.Close()
	}
	if d.lock != nil {
		d.lock.Close()
	}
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
func (r *Replica) persist(key string, oldLen, shared int, c *cell) bool {
	if r.disk == nil {
		return true
	}
	err := r.disk.db.Update(func(tx *yogadb.WriteTx) error {
		return writeCell(tx, key, oldLen, shared, c.log, c.value)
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

// writeCell replaces only the changed suffix. Failed CAS and deletion keep
// their history rows so a retry can return the exact original receipt.
func writeCell(tx *yogadb.WriteTx, key string, oldLen, shared int, log []LogEntry, value *Value) error {
	for i := shared; i < len(log); i++ {
		if log[i].Request.Key != key {
			return fmt.Errorf("Hermes log entry belongs to %q, expected %q", log[i].Request.Key, key)
		}
		buf, err := log[i].MarshalMsg(nil)
		if err != nil {
			return err
		}
		if _, err = tx.Put(historyKey(key, i), buf, 0); err != nil {
			return err
		}
	}
	for i := len(log); i < oldLen; i++ {
		if err := tx.Delete(historyKey(key, i)); err != nil {
			return err
		}
	}
	row := "v" + diskKey(key)
	if value == nil {
		return tx.Delete(row)
	}
	_, err := tx.Put(row, value.Value, value.Vtyp)
	return err
}

func sharedHistory(old, next []LogEntry) int {
	for i := 0; i < min(len(old), len(next)); i++ {
		if old[i].Hlc != next[i].Hlc || !old[i].Request.equal(next[i].Request) {
			return i
		}
	}
	return min(len(old), len(next))
}

func (view diskView) save(tx *yogadb.WriteTx) error {
	var buf bytes.Buffer
	if err := gob.NewEncoder(&buf).Encode(view); err != nil {
		return err
	}
	_, err := tx.Put("view", buf.Bytes(), 0)
	return err
}

// install atomically replaces the previous owner's keys and the identity
// that can vouch for them. Ordinary deletes here are rollbackable in YogaDB.
func (d *replicaStore) install(owner string, roster Roster, old, next map[string]*cell) error {
	view := d.view
	view.Owner, view.Roster, view.Joined = owner, roster, nil
	err := d.db.Update(func(tx *yogadb.WriteTx) error {
		for key, c := range old {
			if next[key] == nil && len(c.log) > 0 {
				if err := writeCell(tx, key, len(c.log), 0, nil, nil); err != nil {
					return err
				}
			}
		}
		for key, c := range next {
			var prev []LogEntry
			if prior := old[key]; prior != nil {
				prev = prior.log
			}
			shared := sharedHistory(prev, c.log)
			if shared != len(prev) || shared != len(c.log) {
				if err := writeCell(tx, key, len(prev), shared, c.log, c.value); err != nil {
					return err
				}
			}
		}
		return view.save(tx)
	})
	if err == nil {
		d.view = view
	}
	return err
}
