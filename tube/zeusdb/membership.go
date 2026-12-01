package zeusdb

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"maps"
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
	table := fmt.Sprintf("zeusdb-view-%x", sha256.Sum256([]byte(m.TableSpace)))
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
		for _, name := range slices.Sorted(maps.Keys(s.cfg.Node2Addr)) {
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

func (s *tubeStore) Publish(ctx context.Context, version int64, cp Checkpoint) error {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	b, err := encodeCheckpoint(cp)
	if err != nil {
		return err
	}
	if version == 0 {
		// RenameTable checks destination absence inside the Tube transaction.
		// A delayed or duplicate genesis can never overwrite an active table.
		if _, err := s.client.Write(ctx, s.stage, "view", b, 0, nil, "", 0, false); err != nil {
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
	t, err := s.client.CAS(ctx, s.table, "view", nil, b, 0, nil, "", 0, false, version, 0)
	if err == nil && !t.CASwapped {
		return errors.New("another worker activated the view")
	}
	return err
}

// recoverCut takes the record image from the first witness only (or from
// the manifest, if that witness never installed the source view). Every other
// witness contributes its per-origin prefixes and pending slots, so a report
// without records is enough from them.
func recoverCut(base map[string]*Value, witnesses []Snapshot) (map[string]*Value, error) {
	if len(witnesses) == 0 {
		return nil, errors.New("waiting for a sealed ZeusDB witness")
	}
	first := witnesses[0]
	if !first.Uninstalled {
		if first.Keys == nil {
			return nil, errors.New("ZeusDB recovery baseline has no record image")
		}
		base = first.Keys
	}
	keys := maps.Clone(base)
	if keys == nil {
		keys = map[string]*Value{}
	}
	maxSeq := maps.Clone(first.Seen)
	if maxSeq == nil {
		maxSeq = map[string]uint64{}
	}
	type tag struct {
		o string
		j uint64
	}
	tail := map[tag]Slot{}
	for _, w := range witnesses {
		if !w.Available {
			return nil, errors.New("unsealed witness")
		}
		for o, seq := range w.Seen {
			maxSeq[o] = max(maxSeq[o], seq)
		}
		for _, s := range w.Pending {
			tail[tag{s.Origin, s.Seq}] = s
		}
	}
	for _, o := range slices.Sorted(maps.Keys(maxSeq)) {
		for seq := first.Seen[o]; seq < maxSeq[o]; {
			seq++
			slot, ok := tail[tag{o, seq}]
			if !ok {
				return nil, errors.New("missing durable ZeusDB replay slot")
			}
			for _, c := range slot.Patch {
				if c.Value == nil {
					delete(keys, c.Key)
				} else {
					keys[c.Key] = c.Value
				}
			}
		}
	}
	return keys, nil
}

// witness runs on the local protocol loop. A fresh disk is authoritative
// only for a source roster that actually included its owning incarnation.
// full asks for the record image as well; see replicaStore.snapshot. A
// RAM-only replica answers from its deposed machine by the same rules.
func (s *Service) witness(source Roster, full bool) (Snapshot, error) {
	if s.observed == nil || !s.observed.View.VersionGT(&source.View) || s.fatal() != nil {
		return Snapshot{}, ErrUnavailable
	}
	v := s.header()
	if v.Owner != "" && v.Roster.View.VersionEqual(&source.View) {
		if !maps.Equal(v.Roster.Members, source.Members) {
			return Snapshot{}, errors.New("old ZeusDB roster mismatch")
		}
		return s.image(full)
	}
	if v.Owner != "" && v.Roster.View.VersionGT(&source.View) {
		return Snapshot{}, ErrUnavailable
	}
	for _, id := range append(slices.Clone(v.Joined), v.Owner) {
		if source.Members[id] != "" {
			return Snapshot{Available: true, Uninstalled: true}, nil
		}
	}
	return Snapshot{}, ErrUnavailable
}
func (s *Service) reconcile(ctx context.Context) error {
	var target Roster
	var saved diskView
	if err := s.onLoop(ctx, func() {
		if s.observed != nil && s.observed.Members[s.id] != "" && (s.m == nil || !s.m.roster.View.VersionEqual(&s.observed.View)) {
			target = *s.observed
			saved = s.header()
		}
	}); err != nil || len(target.Members) == 0 {
		return err
	}
	source, revision, err := s.store.Load(ctx)
	if err != nil {
		return err
	}
	if saved.Owner != "" && (revision == 0 || saved.Roster.View.VersionGT(&source.Roster.View) || saved.Roster.View.VersionEqual(&source.Roster.View) && !maps.Equal(saved.Roster.Members, source.Roster.Members)) {
		return s.onLoop(ctx, func() { s.storageErr = errors.New("ZeusDB header conflicts with Tube manifest") })
	}
	next := Checkpoint{Roster: target}
	switch {
	case revision > 0 && target.View.VersionLT(&source.Roster.View):
		return nil
	case revision > 0 && target.View.VersionEqual(&source.Roster.View):
		if !maps.Equal(target.Members, source.Roster.Members) {
			return errors.New("ZeusDB manifest roster mismatch")
		}
		next = source
	default:
		if revision > 0 {
			if time.Now().Before(target.View.CzarLeaseUntilTm.Add(s.member.ClockDriftBound)) {
				return nil
			}
			var witnesses []Snapshot
			// Every retained origin must contribute. A new incarnation can add its
			// sealed predecessor disk even when the previous roster is disjoint.
			var local Snapshot
			if err := s.onLoop(ctx, func() { local, _ = s.witness(source.Roster, true) }); err != nil {
				return err
			}
			if local.Available {
				witnesses = append(witnesses, local)
			}
			for _, id := range slices.Sorted(maps.Keys(source.Roster.Members)) {
				if target.Members[id] == "" {
					continue
				}
				if id == s.id {
					if !local.Available {
						return ErrUnavailable
					}
					continue
				}
				// Only the first witness supplies records. With a local one,
				// or once a peer has, the rest send a report.
				snap, err := s.fetch(ctx, id, target.Routes[id], source.Roster, len(witnesses) == 0)
				if err != nil {
					return err
				}
				witnesses = append(witnesses, snap)
			}
			if len(witnesses) == 0 {
				// A replacement member may own the exclusive previous disk.
				routes := maps.Clone(source.Roster.Routes)
				maps.Copy(routes, target.Routes)
				for _, id := range slices.Sorted(maps.Keys(routes)) {
					if id == s.id {
						continue
					}
					snap, err := s.fetch(ctx, id, routes[id], source.Roster, true)
					if err == nil && snap.Available {
						witnesses = append(witnesses, snap)
						break
					}
				}
			}
			next.Clock = source.Clock
			for _, w := range witnesses {
				next.Clock = max(next.Clock, w.Clock)
			}
			next.Keys, err = recoverCut(source.Keys, witnesses)
			if err != nil {
				return err
			}
		}
		if err := s.store.Publish(ctx, revision, next); err != nil {
			return err
		}
	}
	return s.onLoop(ctx, func() {
		if s.observed == nil || !next.Roster.View.VersionEqual(&s.observed.View) || s.m != nil && s.m.roster.View.VersionEqual(&next.Roster.View) {
			return
		}
		if err := s.adopt(next); err != nil {
			s.storageErr = err
			return
		}
		if next.Keys == nil {
			next.Keys = map[string]*Value{}
		}
		s.transport.retireAbsent(next.Roster.Members)
		s.m = newMachine(s.id, next, s.disk, s.leased)
	})
}
