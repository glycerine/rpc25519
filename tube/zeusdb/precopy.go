package zeusdb

import (
	"context"
	"slices"

	"github.com/glycerine/rpc25519/tube"
	"github.com/glycerine/rpc25519/tube/storesync"
	"github.com/glycerine/yogadb"
)

// Pre-copy. A member that has to be given the store directory holds up its
// view, and so the whole tablespace, until it has it. A node that is about
// to join therefore copies a member's store first, while it is outside the
// roster and nobody waits for it, and joins when it is nearly current. The
// view change that admits it then sends only what differs. The protocol,
// and why the pre-copy never becomes a store by itself, are in
// storesync/precopy.go; this file is ZeusDB's two ends of it.
//
// The giver is a serving member. It neither closes its database nor copies
// it. It puts it into YogaDB's snapshot mode, in which the database's files
// stand still while the database serves (Service.beginSnapshot), pushes
// those files, leaves the mode (Service.endSnapshot), and pushes the log of
// what it wrote meanwhile. The node replays that log on its copy of the
// files (replayLog).

const precopyServicePrefix = "zeusdb-precopy-"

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
// It opens the files as a plain YogaDB, not as a ZeusDB store. Nothing here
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

// canFreeze runs on the event loop. It reports whether this member has a
// database on disk that it can put into snapshot mode now.
//
// A member can while it runs a view, whatever it has accepted in it: the
// pre-copy is only what a later push starts from.
func (s *Service) canFreeze() bool {
	return s.m != nil && s.fatal() == nil && !s.giving && s.taking == nil &&
		s.disk != nil && s.disk.onDisk() && s.disk.db != nil
}

// beginSnapshot puts this member's database into YogaDB's snapshot mode and
// returns the store directory and the files that hold the database as of
// that moment. Nothing writes to those until endSnapshot. The member goes
// on as before; YogaDB keeps what it writes in a log beside the files.
//
// It is done on the event loop, which is what writes to the database, and
// it is short: YogaDB writes out what the database still had in memory.
//
// A member gives one pre-copy at a time, so a database that is found in
// snapshot mode here was left in it by a round that could not end it. It is
// ended first; nothing else would.
func (s *Service) beginSnapshot(ctx context.Context) (dir string, files []string, err error) {
	left := false
	if lerr := s.onLoop(ctx, func() { left = s.disk != nil && s.disk.frozen }); lerr != nil {
		return "", nil, lerr
	}
	if left {
		if err := s.endSnapshot(ctx, storesync.RemoveLog); err != nil {
			return "", nil, err
		}
	}
	err = ErrUnavailable
	lerr := s.onLoop(ctx, func() {
		if !s.canFreeze() || s.disk.frozen {
			return
		}
		var info yogadb.Snapshot
		if info, err = s.disk.db.BeginSnapshot(); err != nil {
			return
		}
		s.disk.frozen = true
		dir = s.disk.path
		for _, f := range info.Files {
			files = append(files, f.AbsPath)
		}
	})
	if lerr != nil {
		return "", nil, lerr
	}
	return dir, files, err
}

// endSnapshot takes this member's database out of snapshot mode and gives
// keep the log of what it wrote in it (leaveSnapshot).
//
// YogaDB then writes the database's files anew, with the log folded in.
// That takes as long as copying them, and it is not done on the event loop:
// the member serves throughout, and YogaDB orders the loop's writes with its
// own. Nothing closes a database in snapshot mode before the member stops,
// so the handle is good for as long as it runs. If the mode cannot be left,
// for want of room on the disk, the database stays in it and the next
// pre-copy that is asked of this member tries again.
func (s *Service) endSnapshot(ctx context.Context, keep func(log []string) error) error {
	var d *replicaStore
	var db *yogadb.FlexDB
	if err := s.onLoop(ctx, func() {
		if s.disk != nil && s.disk.frozen && s.disk.db != nil {
			d, db = s.disk, s.disk.db
		}
	}); err != nil {
		return err
	}
	if db == nil {
		return ErrUnavailable
	}
	if err := leaveSnapshot(db, keep); err != nil {
		return err
	}
	// If the loop has ended, nobody reads this any more.
	_ = s.onLoop(context.Background(), func() { d.frozen = false })
	return nil
}

// servePrecopy registers this member to give pre-copies of its store.
func (s *Service) servePrecopy() error {
	return storesync.ServePrecopy(storesync.Source{
		Srv: s.member.TubeClient().Srv, Base: s.transport.local.BaseServerName, Names: serviceNames, ID: s.id,
		Begin: s.beginSnapshot, End: s.endSnapshot,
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
