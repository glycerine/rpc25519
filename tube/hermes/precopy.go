package hermes

import (
	"context"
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
// How long depends on whether the filesystem can clone a file; see
// storesync.Snapshot.
//
// Any replica that has installed a view can give one, whatever it has
// accepted since: the pre-copy is only what a later push starts from.
func (r *Replica) snapshot() (string, storesync.SnapshotStats, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.stopped || r.storeErr != nil || r.giving || r.taking != nil || r.data == nil ||
		r.disk == nil || !r.disk.onDisk() || r.disk.db == nil {
		return "", storesync.SnapshotStats{}, ErrUnavailable
	}
	start := time.Now()
	r.disk.suspend()
	snap, stats, err := storesync.Snapshot(r.disk.path)
	if rerr := r.disk.resume(); rerr != nil {
		storesync.Discard(snap)
		r.failStore(rerr)
		return "", stats, r.storeErr
	}
	stats.Paused = time.Since(start)
	r.lastSnapshot = stats
	return snap, stats, err
}

// servePrecopy registers this member to give pre-copies of its store
// directory. base is the base server name of the clients it dials to push.
func (s *Service) servePrecopy(base string) error {
	node := s.member.TubeClient()
	return storesync.ServePrecopy(storesync.Source{
		Srv: node.Srv, Base: base, Names: serviceNames, ID: s.replica.id,
		Snapshot: func(context.Context) (string, storesync.SnapshotStats, error) { return s.replica.snapshot() },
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
