package hermes

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"net/url"
	"slices"

	"github.com/glycerine/rpc25519/tube"
)

// Hermes takes two things from Tube and nothing else: the membership upcalls,
// each a roster with its view version and what the membership service
// vouches for about every member, and the operating grants. It reads and
// writes no key in Raft. Everything a view change needs beyond the roster
// comes from the members of the new view themselves.

func roster(reply *tube.PingReply) (Roster, error) {
	if reply == nil || reply.Vers == nil || reply.Members == nil || reply.Vers.CzarLeaseUntilTm.IsZero() {
		return Roster{}, errors.New("incomplete Tube membership snapshot")
	}
	v := Roster{View: *reply.Vers, Members: map[string]string{}, Routes: map[string]string{}, Tenure: map[string]Tenure{}}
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
		v.Tenure[d.Det.PeerID] = Tenure{Epoch: d.TenureEpoch, Version: d.TenureVersion, Founder: d.Founder}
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

var errNoCurrentReplica = errors.New("Hermes view has no replica that the membership service vouches for as current")

// vouched reports whether a store that last installed header is current: its
// node has been in every view since, so none can have made progress without
// that store. See tube.PeerDetailPlus.TenureEpoch.
func vouched(t Tenure, header tube.RMVersionTuple) bool {
	return t.Epoch > 0 && (t.Epoch < header.CzarLeaseEpoch ||
		t.Epoch == header.CzarLeaseEpoch && t.Version <= header.WithinCzarVersion)
}

// planView decides the image of the view target from one report per member.
//
// If a member has installed the view, its plan is the plan. Otherwise every
// report describes a sealed store. The base is the newest view held by a
// vouched store; any view that made progress after it would have needed that
// store. A write commits only when every member has accepted it, so the
// accepted state of any one store at the base holds every committed write;
// what else it holds are proposals whose callers were never answered. The
// image is the accepted state of one such store, the donor. The donor is
// picked from the reports alone, so every member picks the same one: the
// lowest id among the stores at the base that know which of their keys are
// unvalidated, or, if none does, the lowest id among all of them.
func planView(target Roster, reports map[string]Report) (Plan, error) {
	ids := memberIDs(target)
	var clock tube.HLC
	for _, id := range ids {
		r, ok := reports[id]
		if !ok {
			return Plan{}, fmt.Errorf("no report from Hermes member %s", id)
		}
		if r.Installed {
			return r.Plan, nil
		}
		if r.Held && !target.View.VersionGT(&r.Header) {
			return Plan{}, fmt.Errorf("Hermes member %s holds view %v, not older than the view to install", id, r.Header.Short())
		}
		clock = max(clock, r.Clock)
	}
	var base *tube.RMVersionTuple
	founder := false
	for _, id := range ids {
		r, t := reports[id], target.Tenure[id]
		switch {
		case r.Held && vouched(t, r.Header):
			if base == nil || r.Header.VersionGT(base) {
				header := r.Header
				base = &header
			}
		case !r.Held && t.Founder:
			founder = true
		}
	}
	if base == nil {
		if founder {
			return Plan{Genesis: true, Clock: clock}, nil
		}
		return Plan{}, errNoCurrentReplica
	}
	p := Plan{Base: *base, Clock: clock}
	for _, id := range ids {
		r := reports[id]
		if !r.Held || !r.Header.VersionEqual(base) {
			continue
		}
		if p.Donor == "" || r.Exact && !p.Exact {
			p.Donor, p.Exact = id, r.Exact
		}
	}
	if p.Exact {
		p.Patch = reports[p.Donor].Pending
	}
	return p, nil
}

// patchFor returns the changes that bring the replica id, which reported
// mine, to the plan's image: for each key the state to hold, or nil to hold
// nothing. ok is false if the replica cannot get there by changing a few
// keys and has to be given the image whole. donor is the donor's report to
// this replica, which answers for the keys this replica asked about.
//
// A replica at the base that knows its unvalidated keys differs from the
// donor only on the keys that either of them has unvalidated: a key that
// both have validated was committed in the state they hold, and a committed
// state is the same everywhere.
func (p Plan) patchFor(id string, mine, donor Report) (map[string]*KeyState, bool) {
	if p.Genesis {
		return nil, !mine.Held // an empty store is the empty image
	}
	if !mine.Held || !mine.Header.VersionEqual(&p.Base) {
		return nil, false
	}
	if id == p.Donor {
		return nil, true
	}
	if !p.Exact || !mine.Exact {
		return nil, false
	}
	changes := make(map[string]*KeyState, len(p.Patch)+len(mine.Pending))
	for key, state := range p.Patch {
		changes[key] = state
	}
	for key := range mine.Pending {
		if _, patched := p.Patch[key]; patched {
			continue
		}
		switch state := donor.Wanted[key]; {
		case state != nil:
			changes[key] = state
		case slices.Contains(donor.Absent, key):
			changes[key] = nil
		default:
			return nil, false // the donor did not answer for this key
		}
	}
	return changes, true
}

// sealed describes what this replica holds for a view change, with its
// accepted states for keys. Caller holds r.mu.
func (r *Replica) sealed(keys []string) Report {
	if r.taking != nil {
		return *r.taking // the store is closed while its directory is replaced
	}
	rep := Report{Clock: r.clock}
	switch {
	case r.data != nil:
		// This process ran the view, so it knows what it has not seen
		// validated.
		rep.Held, rep.Header, rep.Exact = true, r.data.View, true
		for key, c := range r.cells {
			if !c.valid && c.state.Revision != 0 {
				if rep.Pending == nil {
					rep.Pending = map[string]*KeyState{}
				}
				rep.Pending[key] = c.state.clone()
			}
		}
	case r.disk != nil && r.disk.view.Owner != "":
		// A store an earlier incarnation left, or a copy of another
		// member's directory.
		rep.Held, rep.Header = true, r.disk.view.Roster.View
	}
	r.answer(&rep, keys)
	return rep
}

// answer fills in this replica's accepted states for keys. Caller holds r.mu.
func (r *Replica) answer(rep *Report, keys []string) {
	for _, key := range keys {
		if c := r.cells[key]; c != nil && c.state.Revision != 0 {
			if rep.Wanted == nil {
				rep.Wanted = map[string]*KeyState{}
			}
			rep.Wanted[key] = c.state.clone()
		} else {
			rep.Absent = append(rep.Absent, key)
		}
	}
}

// report answers member from for the view this replica has observed, and for
// no other: an older one is over, and a newer one it has not heard of yet.
func (r *Replica) report(from string, q ReportRequest) (Report, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.stopped || r.storeErr != nil || r.observed == nil || !r.observed.View.VersionEqual(&q.View) ||
		r.observed.Members[from] == "" {
		return Report{}, false
	}
	if r.data != nil && r.data.View.VersionEqual(&q.View) {
		rep := Report{Installed: true, Plan: r.plan}
		if !r.touched {
			r.answer(&rep, q.Keys) // still exactly the image
		}
		return rep, true
	}
	return r.sealed(q.Keys), true
}

// reportFunc asks the incarnation id at addr what it holds for the change to
// view, and for its accepted states of keys. imageFunc copies from it the
// image that view starts from; it answers only while it holds exactly that.
type reportFunc func(ctx context.Context, id, addr string, view tube.RMVersionTuple, keys []string) (Report, error)
type imageFunc func(ctx context.Context, id, addr string, view tube.RMVersionTuple) (map[string]*KeyState, error)

// recovery is how a replica reaches the other members during a view change.
type recovery struct {
	ask  reportFunc
	pull imageFunc
	// sync and expect are set where there is a store directory to replace
	// (dirsync.go). expect opens this node's jsync gate to one member.
	sync   dirSyncFunc
	expect func(id string)
}

// reconcile installs the observed view if this replica has not yet. Network
// requests run outside the data-plane lock.
func (r *Replica) reconcile(ctx context.Context, net recovery) error {
	r.mu.Lock()
	if r.stopped || r.storeErr != nil || r.observed == nil || r.observed.Members[r.id] == "" || r.giving || r.taking != nil ||
		r.data != nil && r.observed.View.VersionEqual(&r.data.View) {
		err := r.storeErr
		r.mu.Unlock()
		return err
	}
	target := *r.observed
	mine := r.sealed(nil)
	r.mu.Unlock()
	// Members of an earlier view may hold operating grants until the czar
	// lease that this view was created under has run out. Only a store that
	// holds nothing can be looking at the start of a tablespace, which has
	// no earlier view; it asks first and is told.
	fenced := r.now().Before(target.View.CzarLeaseUntilTm.Add(r.drift))
	if fenced && mine.Held {
		return nil
	}
	keys := slices.Sorted(maps.Keys(mine.Pending))
	reports := map[string]Report{r.id: mine}
	for _, id := range memberIDs(target) {
		if id == r.id {
			continue
		}
		rep, err := net.ask(ctx, id, target.Routes[id], target.View, keys)
		if err != nil {
			return fmt.Errorf("report from Hermes member %s: %w", id, err)
		}
		reports[id] = rep
	}
	plan, err := planView(target, reports)
	if err != nil {
		return err
	}
	if fenced && !plan.Genesis {
		return nil
	}
	if changes, ok := plan.patchFor(r.id, mine, reports[plan.Donor]); ok {
		return r.advance(target, plan, changes)
	}
	// This store cannot be brought to the image by changing a few keys. It
	// has to be given the image by a member that has installed the view.
	// None may have yet; the next attempt finds one.
	var installed []string
	for _, id := range memberIDs(target) {
		if reports[id].Installed {
			installed = append(installed, id)
		}
	}
	if len(installed) == 0 {
		return fmt.Errorf("no member has installed Hermes view %v yet: %w", target.View.Short(), ErrUnavailable)
	}
	// With a directory on both sides, take the giver's directory: only what
	// differs from this one crosses the network (dirsync.go).
	if net.sync != nil {
		if replaced, err := r.takeDir(ctx, target, plan, mine, installed, net); replaced || err != nil {
			return err
		}
	}
	// Otherwise copy the image key by key.
	err = ErrUnavailable
	for _, id := range installed {
		var image map[string]*KeyState
		if image, err = net.pull(ctx, id, target.Routes[id], target.View); err == nil {
			r.mu.Lock()
			defer r.mu.Unlock()
			return r.installPlan(Checkpoint{Roster: target, Keys: image}, plan)
		}
	}
	return fmt.Errorf("copy of the Hermes image for view %v: %w", target.View.Short(), err)
}

// advance installs target on top of what this replica holds: its own accepted
// states with changes applied.
func (r *Replica) advance(target Roster, plan Plan, changes map[string]*KeyState) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.stopped || r.observed == nil || !r.observed.View.VersionEqual(&target.View) ||
		r.data != nil && r.data.View.VersionEqual(&target.View) {
		return nil // the view moved on, or another attempt got here first
	}
	image := make(map[string]*KeyState, len(r.cells))
	for key, c := range r.cells {
		if c.state.Revision != 0 {
			state := c.state
			image[key] = &state
		}
	}
	for key, state := range changes {
		if state == nil {
			delete(image, key)
		} else {
			image[key] = state
		}
	}
	return r.installPlan(Checkpoint{Roster: target, Keys: image}, plan)
}

// imagePageBytes bounds the value bytes in one page of an image copy, well
// inside what one fragment may carry. A datastore of any size is copied page
// by page.
const imagePageBytes = 256 << 10

// page serves member from one page of the image the view q.View started
// from. A replica serves it only while it holds exactly that: it has
// installed the view and nothing has been proposed or accepted in it. That
// lasts until every member has installed, which is as long as anyone can
// need a copy. The states do not change in that time, so the pages of one
// copy are consistent.
func (r *Replica) page(from string, q ImageRequest) (ImagePage, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.stopped || r.storeErr != nil || r.data == nil || !r.data.View.VersionEqual(&q.View) ||
		r.data.Members[from] == "" || r.touched {
		return ImagePage{}, false
	}
	if r.pages == nil {
		r.pages = make([]string, 0, len(r.cells))
		for key, c := range r.cells {
			if c.state.Revision != 0 {
				r.pages = append(r.pages, key)
			}
		}
		slices.Sort(r.pages)
	}
	keys := r.pages
	at := 0
	if q.Resume {
		at, _ = slices.BinarySearch(keys, q.After)
		if at < len(keys) && keys[at] == q.After {
			at++
		}
	}
	var out ImagePage
	size := 0
	for at < len(keys) {
		state := r.cells[keys[at]].state.clone()
		n := len(keys[at])
		if state.Value != nil {
			n += len(state.Value.Value)
		}
		if state.Reply.Before != nil {
			n += len(state.Reply.Before.Value)
		}
		if len(out.Rows) > 0 && size+n > imagePageBytes {
			break
		}
		out.Rows = append(out.Rows, ImageRow{Key: keys[at], State: state})
		size += n
		at++
	}
	out.More = at < len(keys)
	return out, true
}

// copyImage assembles an image from the pages that fetch returns.
func copyImage(view tube.RMVersionTuple, fetch func(ImageRequest) (ImagePage, error)) (map[string]*KeyState, error) {
	image := map[string]*KeyState{}
	q := ImageRequest{View: view}
	for {
		page, err := fetch(q)
		if err != nil {
			return nil, err
		}
		for _, row := range page.Rows {
			if row.State == nil || q.Resume && row.Key <= q.After {
				return nil, errors.New("invalid Hermes image page")
			}
			image[row.Key] = row.State
			q.After, q.Resume = row.Key, true
		}
		if !page.More {
			return image, nil
		}
		if len(page.Rows) == 0 {
			return nil, errors.New("empty Hermes image page")
		}
	}
}

func memberIDs(v Roster) []string {
	ids := make([]string, 0, len(v.Members))
	for id := range v.Members {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	return ids
}

// installed reports whether this replica has installed a view.
func (r *Replica) installed() bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.data != nil
}

func (r *Replica) target() Roster {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.observed == nil {
		return Roster{}
	}
	return *r.observed // immutable once published
}
