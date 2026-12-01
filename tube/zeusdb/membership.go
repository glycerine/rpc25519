package zeusdb

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"net/url"
	"slices"
	"time"

	"github.com/glycerine/rpc25519/tube"
)

// ZeusDB takes two things from Tube and nothing else: the membership
// upcalls, each a roster with its view version and what the membership
// service vouches for about every member, and the operating grants. It reads
// and writes no key in Raft. Everything a view change needs beyond the roster
// comes from the members of the new view themselves, as in Zeus: they keep
// the R-INVs they have accepted until validation, and on a new view they
// compare what they hold and replay what any of them is missing.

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

// Report is what one member holds when a view change reaches it. Once it has
// observed the new view it accepts nothing more in the old one, so a report
// stays true until the member installs the new view.
type Report struct {
	// Installed says the member has installed the new view already, and
	// Plan is the plan it installed. The other fields are then unset.
	Installed bool
	Plan      Plan

	// Held says the member's store has installed a view, and Header which.
	// A store that is not held is empty.
	Held   bool
	Header tube.RMVersionTuple
	// The store's contiguous prefix of each origin's slots in the Header
	// view, the accepted slots it has not seen validated, and its clock.
	Seen    map[string]uint64
	Pending []Slot
	Clock   tube.HLC
}

// Plan says how the members of a new view arrive at the one image it starts
// from. It is a function of their reports, so every member computes the same
// one. It carries no records beyond the tail.
type Plan struct {
	// Genesis: no member holds anything and the tablespace's founder is
	// among them. The image is empty.
	Genesis bool
	// Base is the latest view installed by a member that the membership
	// service vouches for as current. The image is what Base started from
	// plus, for each origin, its first Cut slots of Base.
	Base tube.RMVersionTuple
	Cut  map[string]uint64
	// Tail holds, by origin and in sequence, every slot of Cut that some
	// store at Base lacks. No slot in it has been validated anywhere,
	// because validation needs every member to have accepted it, so each is
	// still held, with its patch, by a member that accepted it.
	Tail  []Slot
	Clock tube.HLC
}

var errNoCurrentReplica = errors.New("ZeusDB view has no replica that the membership service vouches for as current")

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
// store. Every store at the base, vouched or not, started that view from
// the same image and has accepted a prefix of each origin's slots, and
// every published slot is in all of them. The image takes each origin's
// longest prefix: a slot that any member accepted may have been published,
// and one that was not is an invocation whose caller was never answered.
func planView(target Roster, reports map[string]Report) (Plan, error) {
	ids := slices.Sorted(maps.Keys(target.Members))
	var clock tube.HLC
	for _, id := range ids {
		r, ok := reports[id]
		if !ok {
			return Plan{}, fmt.Errorf("no report from ZeusDB member %s", id)
		}
		if r.Installed {
			return r.Plan, nil
		}
		if r.Held && !target.View.VersionGT(&r.Header) {
			return Plan{}, fmt.Errorf("ZeusDB member %s holds view %v, not older than the view to install", id, r.Header.Short())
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
	p := Plan{Base: *base, Cut: map[string]uint64{}, Clock: clock}
	var witnesses []string
	for _, id := range ids {
		if r := reports[id]; r.Held && r.Header.VersionEqual(base) {
			witnesses = append(witnesses, id)
			for origin, seq := range r.Seen {
				p.Cut[origin] = max(p.Cut[origin], seq)
			}
		}
	}
	for _, origin := range slices.Sorted(maps.Keys(p.Cut)) {
		cut := p.Cut[origin]
		floor, donor := cut, ""
		for _, id := range witnesses {
			seen := reports[id].Seen[origin]
			floor = min(floor, seen)
			if donor == "" && seen == cut {
				donor = id
			}
		}
		// One store holds the whole prefix, and so every slot above the
		// floor. Taking them all from it keeps the patches consistent with
		// each other.
		have := map[uint64]Slot{}
		for _, s := range reports[donor].Pending {
			if s.Origin == origin {
				have[s.Seq] = s
			}
		}
		for seq := floor; seq < cut; {
			seq++
			s, ok := have[seq]
			if !ok {
				return Plan{}, errors.New("missing durable ZeusDB replay slot")
			}
			p.Tail = append(p.Tail, s)
		}
	}
	return p, nil
}

// missing returns the slots of the plan that a store with the given header
// and prefixes lacks, in the order to apply them, and whether applying them
// to that store yields the plan's image. If not, the store has to be
// replaced by a copy of the image.
func (p Plan) missing(held bool, header tube.RMVersionTuple, seen map[string]uint64) ([]Slot, bool) {
	if p.Genesis {
		return nil, !held // an empty store is the empty image
	}
	if !held || !header.VersionEqual(&p.Base) {
		return nil, false
	}
	for origin, seq := range seen {
		if seq > p.Cut[origin] {
			return nil, false // holds a slot the image does not
		}
	}
	next := maps.Clone(seen)
	if next == nil {
		next = map[string]uint64{}
	}
	var slots []Slot
	for _, s := range p.Tail {
		switch {
		case s.Seq <= next[s.Origin]:
		case s.Seq == next[s.Origin]+1:
			slots = append(slots, s)
			next[s.Origin] = s.Seq
		default:
			return nil, false
		}
	}
	for origin, cut := range p.Cut {
		if next[origin] != cut {
			return nil, false
		}
	}
	return slots, true
}

// report runs on the event loop. It answers for the view this member has
// observed and for no other: an older one is over, and a newer one it has
// not heard of yet.
func (s *Service) report(view tube.RMVersionTuple) (Report, bool) {
	if s.observed == nil || !s.observed.View.VersionEqual(&view) || s.fatal() != nil {
		return Report{}, false
	}
	if s.m != nil {
		return Report{Installed: true, Plan: s.plan}, true
	}
	if s.taking != nil {
		return *s.taking, true // the store is closed while its directory is replaced
	}
	h := s.header()
	snap, err := s.image(false)
	if err != nil {
		return Report{}, false
	}
	return Report{Held: h.Owner != "", Header: h.Roster.View, Seen: snap.Seen, Pending: snap.Pending, Clock: snap.Clock}, true
}

// reconcile installs the observed view if this member has not yet. It runs
// off the event loop, one call at a time.
func (s *Service) reconcile(ctx context.Context) error {
	var target Roster
	var mine Report
	var wanted bool
	if err := s.onLoop(ctx, func() {
		if s.observed != nil && s.observed.Members[s.id] != "" && s.m == nil && !s.giving {
			target = *s.observed
			mine, wanted = s.report(target.View)
		}
	}); err != nil || !wanted {
		return err
	}
	// Members of an earlier view may hold operating grants until the czar
	// lease that this view was created under has run out. Only a store that
	// holds nothing can be looking at the start of a tablespace, which has
	// no earlier view; it asks first and is told.
	fenced := time.Now().Before(target.View.CzarLeaseUntilTm.Add(s.member.ClockDriftBound))
	if fenced && mine.Held {
		return nil
	}
	reports := map[string]Report{s.id: mine}
	for _, id := range slices.Sorted(maps.Keys(target.Members)) {
		if id == s.id {
			continue
		}
		r, err := s.ask(ctx, id, target.Routes[id], target.View)
		if err != nil {
			return fmt.Errorf("report from ZeusDB member %s: %w", id, err)
		}
		reports[id] = r
	}
	plan, err := planView(target, reports)
	if err != nil {
		return err
	}
	if fenced && !plan.Genesis {
		return nil
	}
	var image map[string]*Value
	if _, ok := plan.missing(mine.Held, mine.Header, mine.Seen); !ok {
		// This store cannot be brought to the image by replay. It has to be
		// given the image by a member that has installed the view. None may
		// have yet; the next attempt finds one.
		var installed []string
		for _, id := range slices.Sorted(maps.Keys(target.Members)) {
			if reports[id].Installed {
				installed = append(installed, id)
			}
		}
		if len(installed) == 0 {
			return fmt.Errorf("no member has installed ZeusDB view %v yet: %w", target.View.Short(), ErrUnavailable)
		}
		// With a directory on both sides, take the giver's directory: only
		// what differs from this one crosses the network (dirsync.go).
		if s.sync != nil {
			if replaced, err := s.takeDir(ctx, target, plan, mine, installed); replaced || err != nil {
				return err
			}
		}
		// Otherwise copy the image record by record.
		err = ErrUnavailable
		for _, id := range installed {
			if id == s.id {
				continue
			}
			if image, err = s.pull(ctx, id, target.Routes[id], target.View); err == nil {
				break
			}
		}
		if err != nil {
			return fmt.Errorf("copy of the ZeusDB image for view %v: %w", target.View.Short(), err)
		}
		if image == nil {
			image = map[string]*Value{}
		}
	}
	return s.onLoop(ctx, func() {
		if err := s.install(target, plan, image); err != nil {
			s.storageErr = err
		}
	})
}

// install runs on the event loop. With a nil image the store is advanced by
// the plan's tail; otherwise it is made to hold image.
func (s *Service) install(target Roster, plan Plan, image map[string]*Value) error {
	if s.observed == nil || !s.observed.View.VersionEqual(&target.View) || s.m != nil || s.fatal() != nil || s.giving {
		return nil // the view moved on, or another attempt got here first
	}
	clock := plan.Clock
	keys := image
	if image == nil {
		h := s.header()
		snap, err := s.image(false)
		if err != nil {
			return err
		}
		slots, ok := plan.missing(h.Owner != "", h.Roster.View, snap.Seen)
		if !ok {
			return nil // decided on a report that no longer holds; try again
		}
		if s.disk != nil {
			if err := s.disk.advance(s.id, target, clock, slots); err != nil {
				return err
			}
		}
		switch {
		case s.sealed != nil:
			// The machine of the view being replaced is this member's image
			// in memory. Take its records and add the same slots.
			keys = s.sealed.keys
			clock = max(clock, s.sealed.clock)
			for _, slot := range slots {
				for _, change := range slot.Patch {
					if change.Value == nil {
						delete(keys, change.Key)
					} else {
						keys[change.Key] = change.Value
						clock = max(clock, change.Value.Hlc)
					}
				}
				clock = max(clock, slot.Clock)
			}
		case s.disk != nil && h.Owner != "":
			// A store written by an earlier incarnation of this node.
			full, err := s.disk.snapshot(true)
			if err != nil {
				return err
			}
			keys = full.Keys
			clock = max(clock, full.Clock)
		}
	} else {
		for _, v := range image {
			clock = max(clock, v.Hlc)
		}
		if s.disk != nil {
			if err := s.disk.install(s.id, Checkpoint{Roster: target, Keys: image, Clock: clock}); err != nil {
				return err
			}
		}
	}
	s.start(target, plan, clock, keys)
	return nil
}

// start runs on the event loop, once the store holds the image of target:
// it begins the view on the records keys.
func (s *Service) start(target Roster, plan Plan, clock tube.HLC, keys map[string]*Value) {
	if s.ram != nil {
		s.ram.view = diskView{Cluster: s.ram.view.Cluster, Tablespace: s.ram.view.Tablespace, Owner: s.id, Roster: target}
	}
	s.sealed = nil
	s.plan = plan
	s.pages = nil
	s.transport.retireAbsent(target.Members)
	s.m = newMachineOver(s.id, target, clock, keys, s.disk, s.leased)
	s.m.barrier = true
}
