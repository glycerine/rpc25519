package hermes

import (
	"context"
	"slices"

	"github.com/glycerine/rpc25519/tube"
	"github.com/glycerine/rpc25519/tube/storesync"
	"github.com/glycerine/yogadb"
)

// Pre-copy. A node that has to be given the store directory holds up its
// view, and so the whole tablespace, until it has it. A node that is about
// to join therefore copies a member's store first, while it is outside the
// roster and nobody waits for it, and joins when it is nearly current. The
// view change that admits it then sends only what differs. The protocol,
// and why the pre-copy never becomes a store by itself, are in
// storesync/precopy.go; this file is Hermes' two ends of it.
//
// The giver is a serving member. It neither closes its database nor copies
// it. It puts it into YogaDB's snapshot mode, in which the database's files
// stand still while the database serves (Replica.beginSnapshot), pushes
// those files, leaves the mode (Replica.endSnapshot), and pushes the log of
// what it wrote meanwhile. The node replays that log on its copy of the
// files (replayLog).

const precopyServicePrefix = "hermes-precopy-"

var serviceNames = storesync.Names{Sync: syncServicePrefix, Precopy: precopyServicePrefix}

// Precopy runs before a node starts its RMember. If the node will have to be
// given the store, it pre-copies a member's store now; see
// storesync.PrecopyBeforeJoining for when it does not. cfg is the
// configuration its RMember will be started with.
func Precopy(ctx context.Context, tableSpace string, cfg *tube.TubeConfig, pc storesync.PrecopyConfig) (storesync.PrecopyStats, error) {
	return storesync.PrecopyBeforeJoining(ctx, tableSpace, cfg, serviceNames, func(tubePath string) (string, error) {
		return storePath(tableSpace, cfg, tubePath)
	}, replayLog, pc)
}

// replayLog brings the database in dir, a copy of the files that a member's
// database held when it entered snapshot mode, to what that database held
// when it left the mode: it applies the member's log.
//
// It opens the files as a plain YogaDB, not as a Hermes store. Nothing here
// may write to them but the log: what is kept is afterwards compared, chunk
// by chunk, with the files of a member.
func replayLog(dir string, log []string) error {
	cfg := storeConfig(false)
	cfg.AutoVacuumPct, cfg.DisableBackgroundFlush = 0, true
	db, err := yogadb.OpenFlexDB(dir, cfg)
	if err != nil {
		return err
	}
	db.AllowReads()
	err = db.InjestSnapshotWAL(log)
	db.Close()
	return err
}

// canFreeze reports whether this replica has a database on disk that it can
// put into snapshot mode now. Caller holds r.mu.
//
// Any replica that has installed a view can, whatever it has accepted since:
// the pre-copy is only what a later push starts from.
func (r *Replica) canFreeze() bool {
	return !r.stopped && r.storeErr == nil && !r.giving && r.taking == nil && r.data != nil &&
		r.disk != nil && r.disk.onDisk() && r.disk.db != nil
}

// beginSnapshot puts this replica's database into YogaDB's snapshot mode
// and returns the store directory and the files that hold the database as of
// this call. Nothing writes to those until endSnapshot. The replica goes on
// as before, acceptances and reads alike; YogaDB keeps what it writes in a
// log beside the files.
//
// The call itself is short. It waits for r.mu, which orders every
// acceptance, and under it YogaDB writes out what the database still had in
// memory.
func (r *Replica) beginSnapshot() (dir string, files []string, err error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if !r.canFreeze() || r.disk.frozen {
		return "", nil, ErrUnavailable
	}
	info, err := r.disk.db.BeginSnapshot()
	if err != nil {
		return "", nil, err
	}
	r.disk.frozen = true
	for _, f := range info.Files {
		files = append(files, f.AbsPath)
	}
	return r.disk.path, files, nil
}

// endSnapshot takes this replica's database out of snapshot mode and gives
// keep the log of what it wrote in it (leaveSnapshot).
//
// YogaDB then writes the database's files anew, with the log folded in.
// That takes as long as copying them, and r.mu is not held for it: the
// replica serves throughout. Nothing closes a database in snapshot mode but
// stop, so the handle is good for as long as the replica runs. If the mode
// cannot be left, for want of room on the disk, the database stays in it
// and the next pre-copy that is asked of this replica tries again.
func (r *Replica) endSnapshot(keep func(log []string) error) error {
	r.mu.Lock()
	d := r.disk
	if r.stopped || d == nil || !d.frozen || d.db == nil {
		r.mu.Unlock()
		return ErrUnavailable
	}
	db := d.db
	r.mu.Unlock()
	if err := leaveSnapshot(db, keep); err != nil {
		return err
	}
	r.mu.Lock()
	d.frozen = false
	r.mu.Unlock()
	return nil
}

// inSnapshot reports whether the database is in snapshot mode.
func (r *Replica) inSnapshot() bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.disk != nil && r.disk.frozen
}

// beginPrecopy and endPrecopy are the member's side of a pre-copy round
// (storesync.Source). A member gives one at a time, so a database found in
// snapshot mode at the start of a round was left there by a round that could
// not end it. It is ended first; nothing else would.
func (s *Service) beginPrecopy(context.Context) (dir string, files []string, err error) {
	r := s.replica
	if r.inSnapshot() {
		if err := r.endSnapshot(storesync.RemoveLog); err != nil {
			return "", nil, err
		}
	}
	return r.beginSnapshot()
}

func (s *Service) endPrecopy(_ context.Context, keep func(log []string) error) error {
	return s.replica.endSnapshot(keep)
}

// servePrecopy registers this member to give pre-copies of its store. base
// is the base server name of the clients it dials to push.
func (s *Service) servePrecopy(base string) error {
	node := s.member.TubeClient()
	return storesync.ServePrecopy(storesync.Source{
		Srv: node.Srv, Base: base, Names: serviceNames, ID: s.replica.id,
		Begin: s.beginPrecopy, End: s.endPrecopy,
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
