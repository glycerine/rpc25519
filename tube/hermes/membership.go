package hermes

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/gob"
	"errors"
	"fmt"
	"net/url"
	"slices"
	"time"

	"github.com/glycerine/rpc25519/tube"
)

func roster(reply *tube.PingReply) (Roster, error) {
	if reply == nil || reply.Vers == nil || reply.Members == nil || reply.Vers.CzarLeaseUntilTm.IsZero() {
		return Roster{}, errors.New("incomplete Tube membership snapshot")
	}
	v := Roster{View: *reply.Vers, Members: map[string]string{}, Routes: map[string]string{}}
	names := map[string]bool{}
	add := func(d *tube.PeerDetailPlus) error {
		if d == nil || d.Det == nil || d.Det.Name == "" || d.Det.PeerID == "" ||
			names[d.Det.Name] || v.Members[d.Det.PeerID] != "" {
			return errors.New("invalid Tube member identity")
		}
		names[d.Det.Name] = true
		v.Members[d.Det.PeerID] = d.Det.Name
		// The czar overwrites Det.Addr with the pinger connection's
		// ephemeral source address. Det.URL retains the listening peer.
		u, err := url.Parse(d.Det.URL)
		if err != nil || u.Scheme == "" || u.Host == "" {
			return fmt.Errorf("invalid Tube peer URL for %s", d.Det.Name)
		}
		v.Routes[d.Det.PeerID] = u.Scheme + "://" + u.Host
		return nil
	}
	if err := add(reply.Members.CzarDet); err != nil {
		return Roster{}, err
	}
	if peers := reply.Members.PeerNames; peers != nil {
		for _, d := range peers.All() {
			if err := add(d); err != nil {
				return Roster{}, err
			}
		}
	}
	return v, nil
}

// ManifestStore publishes the complete checkpoint atomically. Version zero
// means the tablespace has never been activated. Reads must be linearizable.
type ManifestStore interface {
	Load(context.Context) (Checkpoint, int64, error)
	Publish(context.Context, int64, Checkpoint) error
}

type tubeStore struct {
	client       *tube.TubeNode
	cfg          *tube.TubeConfig
	table, stage tube.Key
}

func newTubeStore(m *tube.RMember) *tubeStore {
	table := fmt.Sprintf("hermes-view-%x", sha256.Sum256([]byte(m.TableSpace)))
	return &tubeStore{m.TubeClient(), m.Cfg, tube.Key(table), tube.Key(table + "-" + m.TubeClient().PeerID)}
}

func (s *tubeStore) Load(ctx context.Context) (Checkpoint, int64, error) {
	readCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	t, err := s.client.Read(readCtx, s.table, "view", 0, nil)
	if err != nil {
		if errors.Is(err, tube.ErrKeyNotFound) || err.Error() == tube.ErrKeyNotFound.Error() {
			return Checkpoint{}, 0, nil
		}
		// A follower's Tube client normally talks to the czar directly.
		// Refresh its route when a control-record read loses the Raft leader.
		// Each configured voter gets its own bounded probe: one that is cut
		// off for good must not use up the time needed to reach the others.
		names := make([]string, 0, len(s.cfg.Node2Addr))
		for name := range s.cfg.Node2Addr {
			names = append(names, name)
		}
		slices.Sort(names)
		for _, name := range names {
			probe, stop := context.WithTimeout(ctx, time.Second)
			_, _, _, leader, _, _, ckt, e := s.client.GetPeerListFrom(probe, tube.FixAddrPrefix(s.cfg.Node2Addr[name]), name)
			stop()
			if e == nil && leader == name {
				break
			}
			if ckt != nil {
				ckt.Close(nil)
			}
		}
		return Checkpoint{}, 0, err
	}
	cp, err := decodeCheckpoint(t.Val)
	if err != nil {
		return cp, 0, err
	}
	if t.VersionRead <= 0 {
		return cp, 0, errors.New("missing Tube manifest version")
	}
	return cp, t.VersionRead, nil
}

const checkpointFormat uint8 = 2

func compactLogs(logs map[string][]LogEntry) (map[string]*KeyState, error) {
	keys := make(map[string]*KeyState, len(logs))
	for key, log := range logs {
		state := new(KeyState)
		for _, entry := range log {
			if entry.Request.Key != key {
				return nil, fmt.Errorf("misplaced legacy entry for %q", key)
			}
			state.replayLegacy(entry)
		}
		if state.Revision != 0 {
			keys[key] = state
		}
	}
	return keys, nil
}

func decodeCheckpoint(data []byte) (Checkpoint, error) {
	var cp Checkpoint
	dec := gob.NewDecoder(bytes.NewReader(data))
	var format uint8
	if err := dec.Decode(&format); err == nil {
		if format == 1 {
			var old struct {
				Roster Roster
				Keys   map[string][]LogEntry
			}
			if err := dec.Decode(&old); err != nil {
				return cp, err
			}
			cp.Roster = old.Roster
			cp.Keys, err = compactLogs(old.Keys)
			return cp, err
		}
		if format != checkpointFormat {
			return cp, fmt.Errorf("unsupported Hermes checkpoint format %d", format)
		}
		err = dec.Decode(&cp)
		return cp, err
	}
	// The original stream starts directly with a checkpoint struct. Its
	// ordered commands reconstruct receipts, including present empty values.
	type oldValue struct {
		Present bool
		Data    string
	}
	var old struct {
		Roster Roster
		Keys   map[string][]struct {
			Key           string
			ID            uint64
			Kind          Kind
			Expect, Write oldValue
		}
	}
	if err := gob.NewDecoder(bytes.NewReader(data)).Decode(&old); err != nil {
		return cp, err
	}
	value := func(key string, v oldValue) *Value {
		if !v.Present {
			return nil
		}
		return &Value{Key: key, Value: []byte(v.Data)}
	}
	cp.Roster = old.Roster
	cp.Keys = make(map[string]*KeyState, len(old.Keys))
	for key, log := range old.Keys {
		state := new(KeyState)
		for _, q := range log {
			state.replayLegacy(LogEntry{Request: Request{Key: q.Key, ID: q.ID, Kind: q.Kind, Expect: value(q.Key, q.Expect), Write: value(q.Key, q.Write)}})
		}
		if state.Revision != 0 {
			cp.Keys[key] = state
		}
	}
	return cp, nil
}

func (s *tubeStore) Publish(ctx context.Context, version int64, cp Checkpoint) error {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	var b bytes.Buffer
	enc := gob.NewEncoder(&b)
	if err := enc.Encode(checkpointFormat); err != nil {
		return err
	}
	if err := enc.Encode(cp); err != nil {
		return err
	}
	if version == 0 {
		// RenameTable checks destination absence inside the Tube transaction.
		// A delayed or duplicate genesis can never overwrite an active table.
		if _, err := s.client.Write(ctx, s.stage, "view", b.Bytes(), 0, nil, "", 0, false); err != nil {
			return err
		}
		_, err := s.client.RenameTable(ctx, s.stage, s.table, 0, nil)
		if err != nil {
			// A concurrent creator may have won. Clean this incarnation's
			// private stage only once the destination is known to exist.
			if _, v, e := s.Load(ctx); e == nil && v > 0 {
				_, _ = s.client.DeleteTable(ctx, s.stage, 0, nil)
			}
		}
		return err
	}
	t, err := s.client.CAS(ctx, s.table, "view", nil, b.Bytes(), 0, nil, "", 0, false, version, 0)
	if err == nil && !t.CASwapped {
		return errors.New("another worker activated the view")
	}
	return err
}

func (r *Replica) snapshot(source tube.RMVersionTuple) SnapshotReply {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.stopped || r.storeErr != nil || r.observed == nil || !r.observed.View.VersionGT(&source) {
		return SnapshotReply{}
	}
	if r.data == nil || r.data.View.VersionLT(&source) {
		return SnapshotReply{Available: true, Uninstalled: true}
	}
	if !r.data.View.VersionEqual(&source) {
		return SnapshotReply{}
	}
	return r.acceptedSnapshot()
}

// Caller holds r.mu and has established that the source is sealed.
func (r *Replica) acceptedSnapshot() SnapshotReply {
	keys := make(map[string]*KeyState, len(r.cells))
	for k, c := range r.cells {
		if c.state.Revision != 0 {
			keys[k] = c.state.clone()
		}
	}
	return SnapshotReply{Available: true, Keys: keys}
}

// The exclusive store preserves what earlier local incarnations could have
// acknowledged. A fresh process never serves under the previous owner's lease.
func (r *Replica) diskWitness(source Roster) SnapshotReply {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.disk == nil || r.stopped || r.storeErr != nil || r.observed == nil || !r.observed.View.VersionGT(&source.View) {
		return SnapshotReply{}
	}
	v := r.disk.view
	if v.Owner != "" {
		cmp := v.Roster.View.VersionCompare(&source.View)
		if cmp > 0 {
			return SnapshotReply{}
		}
		if cmp == 0 {
			if sameMembers(v.Roster, source) {
				return r.acceptedSnapshot()
			}
			return SnapshotReply{}
		}
		if source.Members[v.Owner] != "" {
			return SnapshotReply{Available: true, Uninstalled: true}
		}
	}
	for _, id := range v.Joined {
		if source.Members[id] != "" {
			return SnapshotReply{Available: true, Uninstalled: true}
		}
	}
	return SnapshotReply{}
}

type snapshotFunc func(context.Context, string, string, tube.RMVersionTuple) (SnapshotReply, error)

// Tube requests and network fetches run outside the data-plane lock.
func (r *Replica) reconcile(ctx context.Context, store ManifestStore, fetch snapshotFunc) error {
	r.mu.Lock()
	if r.stopped || r.storeErr != nil || r.observed == nil || r.observed.Members[r.id] == "" ||
		r.data != nil && r.observed.View.VersionEqual(&r.data.View) {
		err := r.storeErr
		r.mu.Unlock()
		return err
	}
	target := *r.observed
	var saved diskView
	if r.disk != nil {
		saved = r.disk.view
	}
	r.mu.Unlock()
	source, ver, err := store.Load(ctx)
	if err != nil {
		return err
	}
	if saved.Owner != "" && (ver == 0 || saved.Roster.View.VersionGT(&source.Roster.View) ||
		saved.Roster.View.VersionEqual(&source.Roster.View) && !sameMembers(saved.Roster, source.Roster)) {
		r.mu.Lock()
		defer r.mu.Unlock()
		if r.storeErr == nil {
			r.failStore(errors.New("Tube activation record conflicts with the installed Hermes database"))
		}
		return r.storeErr
	}
	if ver > 0 {
		switch target.View.VersionCompare(&source.Roster.View) {
		case -1:
			return nil
		case 0:
			if !sameMembers(target, source.Roster) {
				return errors.New("Tube roster differs from activated roster")
			}
			return r.install(source)
		}
	}
	next := Checkpoint{Roster: target}
	if ver != 0 {
		if r.now().Before(target.View.CzarLeaseUntilTm.Add(r.drift)) {
			return nil
		}
		snap := r.diskWitness(source.Roster)
		for _, id := range memberIDs(source.Roster) {
			if snap.Available {
				break
			}
			if id == r.id {
				snap = r.snapshot(source.Roster.View)
			} else {
				trial, cancel := context.WithTimeout(ctx, 2*time.Second)
				addr := source.Roster.Routes[id]
				if addr == "" { // Activation records written before circuit routes were persisted.
					addr = target.Routes[id]
				}
				snap, err = fetch(trial, id, addr, source.Roster.View)
				cancel()
				if err != nil {
					snap = SnapshotReply{}
					continue
				}
			}
		}
		if !snap.Available {
			return errors.New("waiting for a sealed donor from the last activated view")
		}
		next.Keys = snap.Keys
		if snap.Uninstalled {
			next.Keys = source.Keys
		}
	}
	if err := store.Publish(ctx, ver, next); err != nil {
		return err
	}
	return r.install(next)
}

func memberIDs(v Roster) []string {
	ids := make([]string, 0, len(v.Members))
	for id := range v.Members {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	return ids
}

func (r *Replica) target() Roster {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.observed == nil {
		return Roster{}
	}
	return *r.observed // immutable once published
}
