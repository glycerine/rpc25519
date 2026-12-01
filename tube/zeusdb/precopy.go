package zeusdb

import (
	"context"
	"slices"
	"time"

	"github.com/glycerine/rpc25519/tube"
	"github.com/glycerine/rpc25519/tube/storesync"
)

// Pre-copy. A member that has to be given the store directory holds up its
// view, and so the whole tablespace, until it has it. A node that is about
// to join therefore copies a member's directory first, while it is outside
// the roster and nobody waits for it, and joins when it is nearly current.
// The view change that admits it then sends only what changed since. The
// protocol, and why the pre-copy is never opened as a database, are in
// storesync/precopy.go; this file is ZeusDB's two ends of it.
//
// The giver is a serving member, and its database is neither complete on
// disk nor still. It closes its database handle, clones the files into a
// snapshot directory, opens the database again, and pushes from the
// snapshot (Service.snapshot).

const precopyServicePrefix = "zeusdb-precopy-"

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

// snapshot makes a still and complete copy of this member's store
// directory, beside it, and returns its path. The caller removes it.
//
// It runs on the event loop, which is the only thing that touches the
// store. The database is closed for as long as the snapshot takes, so
// nothing reaches the store meanwhile and nothing is refused: packets and
// calls wait for the loop, as they do behind one another, and the other
// members wait for this one's acknowledgements. How long depends on whether
// the filesystem can clone a file; see storesync.Snapshot.
//
// A member gives one while it runs a view, whatever it has accepted in it:
// the pre-copy is only what a later push starts from.
func (s *Service) snapshot(ctx context.Context) (snap string, stats storesync.SnapshotStats, err error) {
	err = ErrUnavailable
	if lerr := s.onLoop(ctx, func() {
		if s.m == nil || s.fatal() != nil || s.giving || s.taking != nil ||
			s.disk == nil || !s.disk.onDisk() || s.disk.db == nil {
			return
		}
		start := time.Now()
		s.disk.suspend()
		snap, stats, err = storesync.Snapshot(s.disk.path)
		if rerr := s.disk.resume(); rerr != nil {
			storesync.Discard(snap)
			snap, err = "", rerr
			s.storageErr = rerr
			return
		}
		stats.Paused = time.Since(start)
		s.lastSnapshot = stats
	}); lerr != nil {
		return "", stats, lerr
	}
	return snap, stats, err
}

// servePrecopy registers this member to give pre-copies of its store
// directory.
func (s *Service) servePrecopy() error {
	return storesync.ServePrecopy(storesync.Source{
		Srv: s.member.TubeClient().Srv, Base: s.transport.local.BaseServerName, Names: serviceNames, ID: s.id,
		Snapshot: s.snapshot,
	})
}

// precopiedFirst moves the member whose directory this node pre-copied to
// the front of ids. Its directory is the one the pre-copy differs least
// from: two members hold the same records in files that differ.
func precopiedFirst(path string, ids []string) []string {
	giver := storesync.PrecopyGiver(path)
	at := slices.Index(ids, giver)
	if giver == "" || at <= 0 {
		return ids
	}
	return append([]string{giver}, append(slices.Clone(ids[:at]), ids[at+1:]...)...)
}
