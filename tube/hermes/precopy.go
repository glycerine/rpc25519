package hermes

import (
	"context"
	"fmt"
	"slices"
	"time"

	"github.com/glycerine/rpc25519/tube"
	"github.com/glycerine/rpc25519/tube/storesync"
)

// Pre-copy. A node that has to be given the store directory holds up its
// view, and so the whole tablespace, until it has it. A node that is about
// to join therefore copies a member's directory first, while it is outside
// the roster and nobody waits for it, and joins when it is nearly current.
// The view change that admits it then sends only what changed since. The
// protocol, and why the pre-copy is never opened as a database, are in
// storesync/precopy.go; this file is Hermes' two ends of it.
//
// The giver is a serving member, and its database is neither complete on
// disk nor still. It closes its database handle, clones the files into a
// snapshot directory, opens the database again, and pushes from the
// snapshot (Replica.snapshot).

const precopyServicePrefix = "hermes-precopy-"

var serviceNames = storesync.Names{Sync: syncServicePrefix, Precopy: precopyServicePrefix}

// Precopy runs before a node starts its RMember. If the node will have to be
// given the store, it pre-copies a member's store directory now; see
// storesync.PrecopyBeforeJoining for when it does not. cfg is the
// configuration its RMember will be started with.
func Precopy(ctx context.Context, tableSpace string, cfg *tube.TubeConfig, pc storesync.PrecopyConfig) (storesync.PrecopyStats, error) {
	return storesync.PrecopyBeforeJoining(ctx, tableSpace, cfg, serviceNames, func(tubePath string) (string, error) {
		return storePath(tableSpace, cfg, tubePath)
	}, pc)
}

// snapshot makes a still and complete copy of this replica's store
// directory, beside it, and returns its path. The caller removes it.
//
// The database is closed for as long as that takes, and r.mu is held, which
// orders every acceptance and every read of this replica. So nothing reaches
// the store meanwhile and nothing is refused: messages and calls wait, as
// they do behind one another. The other members wait for this one's ACKs.
//
// How long depends on whether the filesystem can clone a file; see
// storesync.Snapshot. limit, if positive, is the longest the snapshot may
// take. Where the files have to be copied and that would take longer, the
// replica finds out beforehand, with its database open, and refuses with
// storesync.ErrSnapshotSlow.
//
// Any replica that has installed a view can give one, whatever it has
// accepted since: the pre-copy is only what a later push starts from.
func (r *Replica) snapshot(limit time.Duration) (string, storesync.SnapshotStats, error) {
	r.mu.Lock()
	path, ok := r.snapshotPath()
	r.mu.Unlock()
	if !ok {
		return "", storesync.SnapshotStats{}, ErrUnavailable
	}
	if limit > 0 {
		need, stats, err := storesync.EstimateSnapshot(path)
		if err != nil {
			return "", stats, err
		}
		if need > limit {
			return "", stats, fmt.Errorf("%w: this filesystem cannot clone files, and copying the %d bytes of the store would take about %v; the limit is %v",
				storesync.ErrSnapshotSlow, stats.Bytes, need.Round(time.Millisecond), limit)
		}
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if now, ok := r.snapshotPath(); !ok || now != path {
		return "", storesync.SnapshotStats{}, ErrUnavailable
	}
	start := time.Now()
	r.disk.suspend()
	if r.whileClosed != nil {
		r.whileClosed()
	}
	snap, stats, err := storesync.Snapshot(path, limit)
	if rerr := r.disk.resume(); rerr != nil {
		storesync.Discard(snap)
		r.failStore(rerr)
		return "", stats, r.storeErr
	}
	stats.Paused = time.Since(start)
	if err == nil {
		r.lastSnapshot = stats
	}
	return snap, stats, err
}

// snapshotPath returns the store directory if this replica can close its
// database for a snapshot now. Caller holds r.mu.
func (r *Replica) snapshotPath() (string, bool) {
	if r.stopped || r.storeErr != nil || r.giving || r.taking != nil || r.data == nil ||
		r.disk == nil || !r.disk.onDisk() || r.disk.db == nil {
		return "", false
	}
	return r.disk.path, true
}

// snapshot is Replica.snapshot for a member. While the database is closed
// the replica takes no grant and no membership upcall, and an RMember whose
// upcalls are not taken stops its heartbeats (storesync.HoldUpcalls). So
// they are held aside and handled once the database is open again.
func (s *Service) snapshot(context.Context) (string, storesync.SnapshotStats, error) {
	release := storesync.HoldUpcalls(s.member)
	snap, stats, err := s.replica.snapshot(s.snapshotLimit)
	held := release()
	for _, update := range held.Rosters {
		s.observe(update)
	}
	for _, grant := range held.Grants {
		s.replica.Renew(grant)
	}
	return snap, stats, err
}

// servePrecopy registers this member to give pre-copies of its store
// directory. base is the base server name of the clients it dials to push.
func (s *Service) servePrecopy(base string) error {
	node := s.member.TubeClient()
	return storesync.ServePrecopy(storesync.Source{
		Srv: node.Srv, Base: base, Names: serviceNames, ID: s.replica.id,
		Snapshot: s.snapshot,
	})
}

// precopiedFirst moves the member whose directory this node pre-copied to
// the front of ids. Its directory is the one the pre-copy differs least
// from: two members hold the same keys in files that differ.
func precopiedFirst(path string, ids []string) []string {
	giver := storesync.PrecopyGiver(path)
	at := slices.Index(ids, giver)
	if giver == "" || at <= 0 {
		return ids
	}
	return append([]string{giver}, append(slices.Clone(ids[:at]), ids[at+1:]...)...)
}
