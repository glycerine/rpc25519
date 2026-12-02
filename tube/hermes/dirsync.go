package hermes

import (
	"context"
	"fmt"

	"github.com/glycerine/rpc25519/tube"
	"github.com/glycerine/rpc25519/tube/storesync"
)

// Directory sync. A replica that cannot be brought to a view's image by
// changing a few keys (a new member, a node that was out of the roster, or a
// process restarted on its predecessor's store, which does not know which of
// its keys were unvalidated) is given the store directory of a member that
// has installed the view. The directory travels by jsync, called through its
// API in package storesync: only the chunks that differ cross the network, so
// a node that restarts on a store that is nearly current is caught up for
// the cost of what it missed.
//
// The giver closes its database so that its directory is a complete and
// still image, pushes it, and opens the database again. It holds exactly the
// view's starting image for as long as that takes: nothing is proposed or
// accepted in a view before every member has installed it, and the taker has
// not. The taker closes its store and stages a directory beside it with the
// same files. The giver pushes into that. When the giver says it is done the
// taker exchanges the staging directory for its store, reads it, and takes
// it over as its own.
//
// A replica without a directory (RAM-only, or Tube's NoDisk) takes no part;
// the image is then copied key by key (Replica.page).

const syncServicePrefix = "hermes-jsync-"

// dirSyncFunc asks the incarnation id at addr to push the store directory of
// a view it has installed into dir on this node. It returns the bytes that
// crossed the network.
type dirSyncFunc func(ctx context.Context, id, addr string, view tube.RMVersionTuple, dir string) (int64, error)

// syncStats describes the last directory this replica took. precopied says
// the push started from a pre-copy that the node made before it joined
// (precopy.go), and not from the store it had.
type syncStats struct {
	from      string
	bytes     int64
	precopied bool
}

// beginGive closes this replica's database for a push of its directory to
// member from, if it holds exactly the image of view. It returns the
// directory. endGive must follow.
//
// A replica whose database is in snapshot mode, for a pre-copy it is giving,
// does not give its directory: closed in that mode, the directory is not the
// database. The taker asks the next member.
func (r *Replica) beginGive(from string, view tube.RMVersionTuple) (dir, addr string, ok bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.stopped || r.storeErr != nil || r.giving || r.taking != nil || r.data == nil || !r.data.View.VersionEqual(&view) ||
		r.data.Members[from] == "" || r.touched || r.disk == nil || !r.disk.onDisk() || r.disk.frozen {
		return "", "", false
	}
	r.giving = true
	r.disk.suspend()
	return r.disk.path, r.data.Routes[from], true
}

func (r *Replica) endGive() {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.giving = false
	if r.stopped {
		return
	}
	if err := r.disk.resume(); err != nil && r.storeErr == nil {
		r.failStore(err)
	}
}

// takeDir replaces this replica's store by the directory of a member that
// has installed the view target, and installs the view on it. It reports
// whether the store was replaced. If no member could give its directory the
// store is as it was, and the caller copies the image key by key. That is
// also so while this replica's database is in snapshot mode, for a pre-copy
// it is giving: it is not closed in that mode.
func (r *Replica) takeDir(ctx context.Context, target Roster, plan Plan, mine Report, from []string, net recovery) (bool, error) {
	r.mu.Lock()
	if r.stopped || r.storeErr != nil || r.giving || r.taking != nil || r.disk == nil || !r.disk.onDisk() || r.disk.frozen ||
		r.observed == nil || !r.observed.View.VersionEqual(&target.View) ||
		r.data != nil && r.data.View.VersionEqual(&target.View) {
		r.mu.Unlock()
		return false, nil
	}
	// Others may ask what this replica holds while its store is closed. The
	// answer does not change before it installs the view.
	held := mine
	r.taking = &held
	path, cluster, tablespace := r.disk.path, r.disk.view.Cluster, r.disk.view.Tablespace
	r.disk.detach()
	r.mu.Unlock()

	// The giver pushes into a staging directory, never into the store: its
	// answer can be lost while its push goes on. The store is exchanged for
	// the staging directory only once the giver has said the push is done.
	var giver string
	var sent int64
	// If this node pre-copied a member's directory before it joined, the
	// staging directory starts as that, and that member is asked first.
	precopied := storesync.PrecopyGiver(path) != ""
	for _, id := range precopiedFirst(path, from) {
		if id == r.id {
			continue
		}
		staging, err := storesync.Stage(path)
		if err != nil {
			break
		}
		net.expect(id)
		n, err := net.sync(ctx, id, target.Routes[id], target.View, staging)
		net.expect("")
		if err == nil {
			// The giver's lock file stayed with the giver.
			err = markStore(staging)
		}
		if err == nil {
			err = storesync.Commit(path, staging)
		}
		if err == nil {
			giver, sent = id, n
			break
		}
		storesync.Discard(staging)
	}

	r.mu.Lock()
	defer r.mu.Unlock()
	r.taking = nil
	if r.stopped {
		return false, ErrUnavailable
	}
	replaced := giver != ""
	if err := r.reopenStore(path, cluster, tablespace, replaced); err != nil {
		r.failStore(fmt.Errorf("reopening the store at %q: %w", path, err))
		return false, r.storeErr
	}
	if !replaced {
		return false, nil
	}
	// This replica now holds what its giver held, read from disk. What it
	// knew of its own earlier view went with the store it gave up.
	r.data = nil
	r.lastSync = syncStats{from: giver, bytes: sent, precopied: precopied}
	h := r.disk.view
	if h.Owner == "" || target.Members[h.Owner] == "" || !h.Roster.View.VersionEqual(&target.View) {
		return true, fmt.Errorf("the store directory given for view %s holds view %s", target.View.Short(), h.Roster.View.Short())
	}
	image := make(map[string]*KeyState, len(r.cells))
	for key, c := range r.cells {
		if c.state.Revision != 0 {
			state := c.state
			image[key] = &state
		}
	}
	return true, r.installPlan(Checkpoint{Roster: target, Keys: image}, plan)
}

// give serves a taker's request for this replica's store directory.
func (p *circuitPeer) give(from string, q SyncRequest) (SyncReply, bool) {
	r := p.svc.replica
	dir, addr, ok := r.beginGive(from, q.View)
	if !ok {
		return SyncReply{}, false
	}
	defer r.endGive()
	node := p.svc.member.TubeClient()
	ctx, cancel := context.WithTimeout(p.ctx, storesync.Timeout)
	defer cancel()
	// Without the lock files: this replica holds the lock on its own.
	sent, err := storesync.PushStore(ctx, node.Srv, p.local.BaseServerName,
		syncServicePrefix+r.id, syncServicePrefix+from, addr, dir, q.Dir)
	if err != nil {
		return SyncReply{}, false
	}
	return SyncReply{Sent: sent}, true
}
