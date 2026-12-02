package zeusdb

import (
	"context"
	"fmt"
	"strings"

	rpc "github.com/glycerine/rpc25519"
	"github.com/glycerine/rpc25519/tube"
	"github.com/glycerine/rpc25519/tube/storesync"
)

// Directory sync. A member whose store cannot be advanced to a view's image
// (a new member, or a node that was out of the roster) is given the store
// directory of a member that has installed the view. The directory travels
// by jsync, called through its API: files are compared in chunks and only
// the chunks that differ cross the network, so a node that restarts on a
// store that is nearly current is caught up for the cost of what it missed.
//
// The taker asks, over its ZeusDB circuit, a member that has installed the
// view. That member, the giver, closes its database handle so that its
// directory is a complete and still image, pushes the directory, and opens
// the database again. It holds exactly the view's starting image for as long
// as that takes: nothing is issued or accepted in a view before every member
// has installed it, and the taker has not.
//
// The taker closes its own store first and stages a directory beside it that
// holds the same files. The giver pushes into that; jsync reuses what is
// there. When the giver says it is done the taker exchanges the staging
// directory for its store, opens it and takes it over as its own
// (Service.adopt). The jsync calls and the staging are in package storesync,
// shared with Hermes.
//
// A replica without a directory (RAM-only, or Tube's NoDisk) takes no part;
// the image is then copied record by record (Service.page).

const syncServicePrefix = "zeusdb-jsync-"

// dirSyncFunc asks the incarnation id at addr to push the store directory of
// a view it has installed into dir on this node. It returns the bytes that
// crossed the network.
type dirSyncFunc func(ctx context.Context, id, addr string, view tube.RMVersionTuple, dir string) (int64, error)

type syncRequest struct {
	View tube.RMVersionTuple
	Dir  string
}

type syncReply struct {
	Sent int64
}

// syncStats describes the last directory this replica took. precopied says
// the push started from a pre-copy that the node made before it joined
// (precopy.go), and not from the store it had.
type syncStats struct {
	from      string
	bytes     int64
	precopied bool
}

// startDirSync registers the taking side of jsync on this member's server.
// s.gate admits only the member this replica has asked for its directory.
func (s *Service) startDirSync() error {
	return storesync.Listen(s.member.TubeClient().Srv, syncServicePrefix+s.id, &s.gate)
}

// pushDir runs on the giver: it sends the directory from to the taker's
// directory to, without the lock files: this replica holds the lock on its
// own.
func (p *circuitPeer) pushDir(ctx context.Context, taker, addr, from, to string) (int64, error) {
	return storesync.PushStore(ctx, p.svc.member.TubeClient().Srv, p.local.BaseServerName,
		syncServicePrefix+p.svc.id, syncServicePrefix+taker, addr, from, to)
}

// canGive runs on the event loop. It reports whether this member can close
// its database to push its directory to taker as the image of view.
//
// The conditions are those for a page of the image: this member holds
// exactly what the view starts from. And its database is not in snapshot
// mode, for a pre-copy it is giving: closed in that mode, the directory is
// not the database. The taker then asks the next member.
func (s *Service) canGive(taker string, view tube.RMVersionTuple) bool {
	return s.m != nil && s.fatal() == nil && !s.giving && s.m.roster.Members[taker] != "" &&
		s.m.roster.View.VersionEqual(&view) && s.m.pristine() && s.disk != nil && s.disk.onDisk() && !s.disk.frozen
}

// give serves a taker's request for this member's store directory.
func (p *circuitPeer) give(c *rpc.Circuit, q syncRequest) (syncReply, bool) {
	s := p.svc
	taker := strings.TrimPrefix(c.RemoteServiceName, servicePrefix)
	var from, addr string
	if err := s.onLoop(p.ctx, func() {
		if !s.canGive(taker, q.View) {
			return
		}
		s.giving = true
		s.disk.suspend()
		from, addr = s.disk.path, s.m.roster.Routes[taker]
	}); err != nil || from == "" {
		return syncReply{}, false
	}
	ctx, cancel := context.WithTimeout(p.ctx, storesync.Timeout)
	sent, err := p.pushDir(ctx, taker, addr, from, q.Dir)
	cancel()
	// The event loop must get the store back even while shutting down.
	resumed := s.onLoop(context.Background(), func() {
		if rerr := s.disk.resume(); rerr != nil {
			s.storageErr = rerr
		}
		s.giving = false
	})
	if resumed != nil {
		_ = s.disk.resume() // the loop has ended; nothing else touches the store
	}
	if err != nil {
		return syncReply{}, false
	}
	return syncReply{Sent: sent}, true
}

func (p *circuitPeer) syncDir(ctx context.Context, id, addr string, view tube.RMVersionTuple, dir string) (int64, error) {
	var out syncReply
	err := p.rpcWithin(ctx, storesync.Timeout, id, addr, syncOp, syncRequest{View: view, Dir: dir}, &out)
	return out.Sent, err
}

// takeDir replaces this replica's store by the directory of a member that
// has installed the view target, and installs the view on it. It reports
// whether the store was replaced. If no member could give its directory the
// store is as it was, and the caller copies the image record by record. That
// is also so while this replica's database is in snapshot mode, for a
// pre-copy it is giving: it is not closed in that mode.
func (s *Service) takeDir(ctx context.Context, target Roster, plan Plan, mine Report, ids []string) (bool, error) {
	var path, cluster, tablespace string
	if err := s.onLoop(ctx, func() {
		if s.observed == nil || !s.observed.View.VersionEqual(&target.View) || s.m != nil || s.fatal() != nil ||
			s.disk == nil || !s.disk.onDisk() || s.giving || s.disk.frozen {
			return
		}
		// Others may ask what this replica holds while its store is closed.
		// The answer does not change before it installs the view.
		held := mine
		s.taking = &held
		path, cluster, tablespace = s.disk.path, s.disk.view.Cluster, s.disk.view.Tablespace
		s.disk.detach()
	}); err != nil || path == "" {
		return false, err
	}
	// The giver pushes into a staging directory, never into the store: its
	// answer can be lost while its push goes on. The store is exchanged for
	// the staging directory only once the giver has said the push is done.
	var from string
	var sent int64
	// If this node pre-copied a member's directory before it joined, the
	// staging directory starts as that, and that member is asked first.
	precopied := storesync.PrecopyGiver(path) != ""
	for _, id := range precopiedFirst(path, ids) {
		if id == s.id {
			continue
		}
		staging, err := storesync.Stage(path)
		if err != nil {
			break
		}
		s.gate.Expect(syncServicePrefix + id)
		n, err := s.sync(ctx, id, target.Routes[id], target.View, staging)
		s.gate.Expect("")
		if err == nil {
			// The giver's lock file stayed with the giver.
			err = markStore(staging)
		}
		if err == nil {
			err = storesync.Commit(path, staging)
		}
		if err == nil {
			from, sent = id, n
			break
		}
		storesync.Discard(staging)
	}
	disk, err := reopenStore(s.id, path, cluster, tablespace)
	if err != nil {
		err = fmt.Errorf("reopening the ZeusDB store at %q: %w", path, err)
		return false, s.onLoop(context.Background(), func() {
			s.taking = nil
			s.storageErr = err
		})
	}
	var adopted error
	if lerr := s.onLoop(context.Background(), func() {
		s.disk, s.taking = disk, nil
		if from == "" {
			return
		}
		s.sealed = nil // this replica's memory is of the store it gave up
		s.lastSync = syncStats{from: from, bytes: sent, precopied: precopied}
		adopted = s.adopt(target, plan)
	}); lerr != nil {
		disk.close() // the loop has ended
		return false, lerr
	}
	return from != "", adopted
}

// adopt runs on the event loop, on a store that has just been replaced by a
// copy of the directory of a member that had installed target. That store
// is the view's image as its giver held it. Check that, take it over as this
// member's, and start the view on it.
func (s *Service) adopt(target Roster, plan Plan) error {
	if s.observed == nil || !s.observed.View.VersionEqual(&target.View) || s.m != nil || s.fatal() != nil {
		return nil // the view moved on; the store is a good image of target for the next change
	}
	h := s.disk.view
	full, err := s.disk.snapshot(true)
	if err != nil {
		return err
	}
	if h.Owner == "" || target.Members[h.Owner] == "" || !h.Roster.View.VersionEqual(&target.View) ||
		len(full.Seen) != 0 || len(full.Pending) != 0 {
		return fmt.Errorf("the store directory given for view %s holds view %s with %d slots accepted",
			target.View.Short(), h.Roster.View.Short(), len(full.Seen))
	}
	clock := max(plan.Clock, full.Clock)
	if err := s.disk.advance(s.id, target, clock, nil); err != nil {
		s.storageErr = err
		return err
	}
	s.start(target, plan, clock, full.Keys)
	return nil
}
