// YogaDB stores the latest accepted state of each register.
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

	"github.com/glycerine/greenpack/msgp"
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
	d.db, err = yogadb.OpenFlexDB(path, &yogadb.Config{NoDisk: noDisk, DisableBackgroundFlush: noDisk, AutoVacuumPct: 0.2})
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
		dec := gob.NewDecoder(bytes.NewReader(raw))
		var format uint8
		legacy := dec.Decode(&format) != nil
		if legacy {
			dec = gob.NewDecoder(bytes.NewReader(raw))
		} else if format != 1 {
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
		if d.view.Roster.Members[r.id] != "" || slices.Contains(d.view.Joined, r.id) {
			return errors.New("reopening a Hermes database requires a fresh Tube incarnation")
		}
		if err := r.restore(d, legacy); err != nil {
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

func (r *Replica) restore(d *replicaStore, legacy bool) error {
	r.cells = make(map[string]*cell)
	err := d.db.View(func(tx *yogadb.ReadOnlyTx) error {
		var scanErr error
		if legacy {
			tx.AscendRange("h", "i", func(row string, buf []byte, _ uint64, _ yogadb.HLC) bool {
				var e LogEntry
				tail, err := e.UnmarshalMsg(buf)
				if err != nil || len(tail) != 0 {
					scanErr = fmt.Errorf("invalid Hermes history at %q", row)
					return false
				}
				state := &r.cell(e.Request.Key).state
				if row != historyKey(e.Request.Key, int(state.Revision)) {
					scanErr = fmt.Errorf("missing or misplaced Hermes history at %q", row)
					return false
				}
				state.replayLegacy(e)
				return true
			})
		} else {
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
		}
		if scanErr != nil {
			return scanErr
		}
		for key, c := range r.cells {
			v := c.state.Value
			buf, found, typ, _, err := tx.Get("v" + diskKey(key))
			if err != nil {
				return err
			}
			if found != (v != nil) || found && (v.Key != key || v.Vtyp != typ || legacy && !bytes.Equal(v.Value, buf)) {
				return fmt.Errorf("Hermes value and metadata disagree for key %q", key)
			}
			if found {
				v.Value = buf
			}
			r.clock = max(r.clock, c.state.Clock)
		}
		return nil
	})
	if err != nil || !legacy {
		return err
	}

	// Replace every history and the disk header in one recoverable transaction.
	err = d.db.Update(func(tx *yogadb.WriteTx) error {
		for key, c := range r.cells {
			if err := writeMetadata(tx, key, &c.state); err != nil {
				return err
			}
			for i := uint64(0); i < c.state.Revision; i++ {
				if err := tx.Delete(historyKey(key, int(i))); err != nil {
					return err
				}
			}
		}
		return d.view.save(tx)
	})
	if err != nil || len(r.cells) == 0 {
		return err
	}
	if _, err = d.db.VacuumVLOG(); err != nil {
		return err
	}
	_, err = d.db.VacuumKV()
	return err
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
func (r *Replica) persist(key string, state *KeyState) bool {
	if r.disk == nil {
		return true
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

// install atomically replaces the previous owner's keys and the identity
// that can vouch for them. Ordinary deletes here are rollbackable in YogaDB.
func (d *replicaStore) install(owner string, roster Roster, old, next map[string]*cell) error {
	view := d.view
	view.Owner, view.Roster, view.Joined = owner, roster, nil
	err := d.db.Update(func(tx *yogadb.WriteTx) error {
		for key, c := range old {
			if next[key] == nil && c.state.Revision != 0 {
				if err := writeCell(tx, key, nil); err != nil {
					return err
				}
			}
		}
		for key, c := range next {
			if err := writeCell(tx, key, &c.state); err != nil {
				return err
			}
		}
		return view.save(tx)
	})
	if err == nil {
		d.view = view
	}
	return err
}
