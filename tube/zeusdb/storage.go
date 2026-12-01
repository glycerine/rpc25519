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
	"os"
	"path/filepath"
	"slices"
	"strings"

	"github.com/glycerine/rpc25519/tube"
	"github.com/glycerine/vfs"
	"github.com/glycerine/yogadb"
	"maps"
)

type diskView struct {
	Cluster, Tablespace, Owner string
	Roster                     Roster
	// Joined records incarnations that opened this store and never installed
	// a view. A crash can occur between Tube publication and local installation.
	Joined        []string
	StampedValues bool // k rows carry an eight-byte origin HLC before the payload
}

type replicaStore struct {
	clock tube.HLC
	db    *yogadb.FlexDB
	lock  io.Closer
	view  diskView
}

func dataPath(m *tube.RMember) (string, error) {
	name := fmt.Sprintf("zeusdb-%x.yogadb", sha256.Sum256([]byte(m.TableSpace)))
	if m.Cfg.NoDisk {
		return name, nil // Each YogaDB handle gets its own in-memory filesystem.
	}
	path := os.Getenv("ZEUSDB_DATA_DIR")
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
		return "", fmt.Errorf("ZeusDB database %q overlaps Tube database %q", dir, raft)
	}
	return dir, nil
}

func openStore(id, path, cluster, tablespace string, noDisk bool) (store *replicaStore, err error) {
	d := &replicaStore{view: diskView{Cluster: cluster, Tablespace: tablespace}}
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
			if _, err := os.Stat(filepath.Join(dir, "zeusdb.lock")); err != nil {
				return nil, fmt.Errorf("directory %q already contains non-ZeusDB data", dir)
			}
		}
		d.lock, err = vfs.Default.Lock(filepath.Join(dir, "zeusdb.lock"))
		if err != nil {
			return nil, fmt.Errorf("lock ZeusDB database %q: %w", dir, err)
		}
	}
	defer func() {
		if err != nil {
			d.close()
		}
	}()
	d.db, err = yogadb.OpenFlexDB(path, &yogadb.Config{NoDisk: noDisk, DisableBackgroundFlush: noDisk, AutoVacuumPct: 0.2})
	if err != nil {
		return nil, err
	}
	d.db.AllowReads()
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
		if d.view.Roster.Members[id] != "" || slices.Contains(d.view.Joined, id) {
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
	d.view.Joined = append(d.view.Joined, id)
	if err = d.db.Update(func(tx *yogadb.WriteTx) error { return putEncoded(tx, "view", d.view) }); err != nil {
		return nil, err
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
	if d.db != nil {
		d.db.Close()
	}
	if d.lock != nil {
		d.lock.Close()
	}
}
func slotKey(o string, j uint64) string {
	return "j" + o + string(binary.BigEndian.AppendUint64(nil, j))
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

func (d *replicaStore) accept(s Slot) error {
	err := d.db.Update(func(tx *yogadb.WriteTx) error {
		for _, c := range s.Patch {
			if c.Value == nil {
				if err := tx.Delete("k" + c.Key); err != nil {
					return err
				}
			} else if err := putValue(tx, c.Key, c.Value); err != nil {
				return err
			}
		}
		if s.Clock > d.clock {
			if err := putClock(tx, s.Clock); err != nil {
				return err
			}
		}
		if err := putEncoded(tx, slotKey(s.Origin, s.Seq), s); err != nil {
			return err
		}
		_, err := tx.Put("p"+s.Origin, binary.BigEndian.AppendUint64(nil, s.Seq), 0)
		return err
	})
	if err == nil {
		d.clock = max(d.clock, s.Clock)
	}
	return err
}
func (d *replicaStore) validate(origin string, lo, hi uint64) error {
	return d.db.Update(func(tx *yogadb.WriteTx) error {
		for i := lo; i < hi; {
			i++
			if err := tx.Delete(slotKey(origin, i)); err != nil {
				return err
			}
		}
		return nil
	})
}

type Snapshot struct {
	Available, Uninstalled bool
	Keys                   map[string]*Value
	Seen                   map[string]uint64
	Pending                []Slot
	Clock                  tube.HLC
}

// snapshot reads the sealed disk. A full snapshot carries every record and
// can serve as the recovery baseline. A report carries only what recoverCut
// takes from every other witness: per-origin prefixes, pending slots, clock.
func (d *replicaStore) snapshot(full bool) (Snapshot, error) {
	snap := Snapshot{Clock: d.clock, Available: true, Seen: map[string]uint64{}}
	if full {
		snap.Keys = map[string]*Value{}
	}
	err := d.db.View(func(tx *yogadb.ReadOnlyTx) error {
		var scanErr error
		tx.AscendRange("j", "k", func(k string, b []byte, _ uint64, _ yogadb.HLC) bool {
			var s Slot
			if d.view.StampedValues {
				scanErr = decode(b, &s)
			} else {
				s, scanErr = decodeLegacySlot(b)
			}
			if scanErr != nil {
				return false
			}
			if k != slotKey(s.Origin, s.Seq) {
				scanErr = errors.New("misplaced ZeusDB slot")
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
		if scanErr != nil || !full {
			return scanErr
		}
		tx.AscendRange("k", "l", func(k string, b []byte, t uint64, _ yogadb.HLC) bool {
			var version tube.HLC
			if d.view.StampedValues {
				if len(b) < 8 {
					scanErr = fmt.Errorf("missing HLC in ZeusDB record %q", k[1:])
					return false
				}
				version = tube.HLC(binary.BigEndian.Uint64(b))
				b = b[8:]
			}
			key := k[1:]
			snap.Keys[key] = &Value{Key: key, Val: bytes.Clone(b), Hlc: version, Vtyp: t}
			return true
		})
		return scanErr
	})
	return snap, err
}
func (d *replicaStore) install(id string, cp Checkpoint) error {
	v := diskView{StampedValues: true, Cluster: d.view.Cluster, Tablespace: d.view.Tablespace, Owner: id, Roster: cp.Roster}
	err := d.db.Update(func(tx *yogadb.WriteTx) error {
		// Clear(true) changes YogaDB's rollback baseline. Individual Deletes
		// keep the old view recoverable until this transaction commits.
		var stale []string
		tx.Ascend("", func(k string, _ []byte, _ uint64, _ yogadb.HLC) bool {
			if k != "view" {
				stale = append(stale, k)
			}
			return true
		})
		for _, k := range stale {
			if err := tx.Delete(k); err != nil {
				return err
			}
		}
		for _, k := range slices.Sorted(maps.Keys(cp.Keys)) {
			v := cp.Keys[k]
			if v == nil {
				return errors.New("invalid nil checkpoint value")
			}
			if err := putValue(tx, k, v); err != nil {
				return err
			}
		}
		if err := putClock(tx, cp.Clock); err != nil {
			return err
		}
		return putEncoded(tx, "view", v)
	})
	if err == nil {
		d.clock = cp.Clock
		d.view = v
	}
	return err
}
