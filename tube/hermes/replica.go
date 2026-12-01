// Package hermes implements a single-key, all-member Hermes RMW protocol.
// Calls with the same key and ID must describe the same immutable request.
package hermes

import (
	"bytes"
	"errors"
	"fmt"
	"maps"
	"math"
	"math/big"
	"sort"
	"sync"
	"time"

	"github.com/glycerine/rpc25519/tube"
	"github.com/glycerine/rpc25519/tube/storesync"
)

func Bytes(v string) *Value { return &Value{Value: []byte(v)} }

func (v *Value) clone() *Value {
	if v == nil {
		return nil
	}
	cp := *v
	cp.Value = bytes.Clone(v.Value)
	return &cp
}

// Equal compares the complete record, including its version and presence.
func (v *Value) Equal(other *Value) bool {
	if v == nil || other == nil {
		return v == other
	}
	return v.Key == other.Key && v.Hlc == other.Hlc && v.Vtyp == other.Vtyp && bytes.Equal(v.Value, other.Value)
}

func (q Request) clone() Request {
	q.Expect, q.Write = q.Expect.clone(), q.Write.clone()
	return q
}

func (q Request) equal(other Request) bool {
	return q.Key == other.Key && q.ID == other.ID && q.Kind == other.Kind &&
		q.Expect.Equal(other.Expect) && q.Write.Equal(other.Write)
}

func (k Kind) isCAS() bool { return k == CAS || k == CAShlc }

// MaxCallerHLCLead bounds how far ahead of this node's physical clock a
// caller-supplied timestamp may be. The origin's clock advances past every
// accepted timestamp and never comes back, at every member and across view
// changes, so an unbounded value could use up the clock for good.
const MaxCallerHLCLead = 30 * 24 * time.Hour

// A requestError is a defect in the request itself. Retrying it, at this
// replica or at another member, cannot succeed.
type requestError struct{ msg string }

func (e *requestError) Error() string { return e.msg }

func reject(format string, args ...any) error {
	return &requestError{fmt.Sprintf(format, args...)}
}

func (q *Request) prepare() error {
	if q.Kind > CAShlc {
		return reject("invalid register command")
	}
	clockInputs := [2]*Value{q.Write, q.Expect}
	if q.Kind.isCAS() && q.Expect != nil {
		expect := *q.Expect
		expect.Key = "" // Request.Key selects the register.
		if q.Kind == CAS {
			expect.Hlc = 0
		}
		q.Expect = &expect
		clockInputs[1] = nil // A comparison operand does not advance the clock.
	}
	for _, v := range clockInputs {
		if v != nil && v.Key != "" && v.Key != q.Key {
			return reject("record key %q differs from request key %q", v.Key, q.Key)
		}
		if v != nil && v.Hlc == math.MaxInt64 {
			return reject("caller HLC has no successor")
		}
		if v != nil && v.Hlc > tube.PhysicalTime48()+tube.HLC(MaxCallerHLCLead) {
			return reject("caller HLC is more than %v ahead of this node's clock", MaxCallerHLCLead)
		}
	}
	return nil
}

func (r Result) clone() Result {
	r.Before = r.Before.clone()
	return r
}

func (q Request) matches(before *Value) bool {
	if q.Expect == nil || before == nil {
		return q.Expect == before
	}
	return q.Expect.Vtyp == before.Vtyp && (q.Kind != CAShlc || q.Expect.Hlc == before.Hlc) &&
		bytes.Equal(q.Expect.Value, before.Value)
}

func (q Request) apply(before *Value, version tube.HLC, swapped bool) (*Value, Result) {
	out := Result{Before: before, Swapped: swapped}
	if q.Kind.isCAS() && !swapped {
		return before, out
	}
	if q.Write == nil && q.Kind != FetchAdd {
		return nil, out
	}
	next := &Value{Key: q.Key, Hlc: version}
	if q.Write != nil {
		next.Value, next.Vtyp = q.Write.Value, q.Write.Vtyp
	}
	if q.Kind == FetchAdd {
		sum := new(big.Int).SetBytes(next.Value)
		if before != nil {
			sum.Add(sum, new(big.Int).SetBytes(before.Value))
			next.Vtyp = before.Vtyp
		}
		next.Value = sum.Bytes()
	}
	return next, out
}

func (t Tag) after(b Tag) bool {
	return t.Round > b.Round || t.Round == b.Round && t.Origin > b.Origin
}

type Roster struct {
	View    tube.RMVersionTuple
	Members map[string]string // Tube incarnation -> member name
	Routes  map[string]string // Tube incarnation -> rpc25519 server URL
	// Tenure is what the membership service vouches for, by member: the
	// view since which that member's node has been in the roster without a
	// break. Recovery uses it to tell a current store from a stale one.
	Tenure map[string]Tenure
}

// Tenure mirrors the tenure fields of tube.PeerDetailPlus. A zero Epoch
// means the membership service does not vouch for the member.
type Tenure struct {
	Epoch, Version int64
	// Founder marks the incarnation that created the tablespace's membership
	// and has been in every view since. Only it may start the tablespace
	// empty.
	Founder bool
}

type Checkpoint struct {
	Roster Roster
	Keys   map[string]*KeyState
}

type cell struct {
	tag     Tag
	valid   bool
	state   KeyState
	acks    map[string]bool
	early   map[Tag]map[string]bool
	pending map[uint64]PeerRequest
	// Replies parked for a caller that has yet to collect them. Reads and
	// updates have separate namespaces: a read's ID is only a waiter handle,
	// and it must never be answered with an update's receipt or the reverse.
	reads    map[uint64]Result
	receipts map[uint64]Result
	refused  map[uint64]error // requests that can never be proposed here
}

// idle reports a cell that is indistinguishable from an untouched key: Valid
// at revision zero, which implies a zero tag, with nothing waiting on it.
func (c *cell) idle() bool {
	return c.valid && c.state.Revision == 0 &&
		len(c.pending)+len(c.reads)+len(c.receipts)+len(c.refused)+len(c.early) == 0
}

// validated runs each time the installed candidate becomes readable. Replies
// parked for callers that never collected them are dropped before the new
// value answers the current waiters.
func (r *Replica) validated(c *cell) {
	clear(c.reads)
	clear(c.receipts)
	clear(c.refused)
	c.valid = true
	r.notify()
	c.drain()
}

func (r *Replica) refuse(c *cell, id uint64, format string, args ...any) []Message {
	delete(c.pending, id)
	if c.refused == nil {
		c.refused = make(map[uint64]error)
	}
	c.refused[id] = reject(format, args...)
	r.notify()
	return nil
}

func newCell() *cell {
	return &cell{valid: true, pending: make(map[uint64]PeerRequest), reads: make(map[uint64]Result), receipts: make(map[uint64]Result)}
}

func (s KeyState) clone() *KeyState {
	s.Value = s.Value.clone()
	s.Reply = s.Reply.clone()
	return &s
}

func (s *KeyState) validFor(key string) bool {
	if s == nil || s.Revision == 0 {
		return false
	}
	for _, value := range [2]*Value{s.Value, s.Reply.Before} {
		if value != nil && (value.Key != key || value.Hlc > s.Clock) {
			return false
		}
	}
	return true
}

func (s *KeyState) receipt(id uint64) (Result, bool) {
	return s.Reply, s.Revision != 0 && s.ID == id
}

// drain runs whenever a value becomes readable, before admitting another
// proposal. This matters when a replica only briefly visits Valid.
func (c *cell) drain() {
	for id, q := range c.pending {
		if q.Command.Kind == Read {
			c.reads[id] = Result{Before: c.state.Value}
			delete(c.pending, id)
		} else if got, ok := c.state.receipt(id); ok {
			c.receipts[id] = got
			delete(c.pending, id)
		} else if q.Revision != nil && *q.Revision < c.state.Revision {
			delete(c.pending, id)
		}
	}
}

var ErrUnavailable = errors.New("replica has no active leased data view")

// errConflict means another operation won the requested revision. The
// caller can issue a new attempt because this one could not have taken effect.
var errConflict = errors.New("a different update won the requested Hermes revision")

// ErrOutcomeUnknown means subsequent updates replaced the only receipt.
var ErrOutcomeUnknown = errors.New("Hermes update outcome is unknown")

func (r *Replica) revision(key string) (uint64, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if !r.open() {
		return 0, false
	}
	c := r.cells[key]
	if c == nil {
		return 0, true
	}
	return c.state.Revision, c.valid
}

// Replica serializes membership, application calls, timers and deliveries.
// Incarnation must be the local Tube peer ID and must change on restart.
type Replica struct {
	clock    tube.HLC // guarded by mu; includes versions learned during replay
	mu       sync.Mutex
	wake     chan struct{}
	id       string
	now      func() time.Time
	drift    time.Duration
	observed *Roster
	data     *Roster
	granted  tube.OperatingLeaseRenewal
	lapsed   time.Time // deadline of a grant already observed expired
	cells    map[string]*cell
	disk     *replicaStore
	failed   chan struct{}
	storeErr error
	stopped  bool

	// View changes (membership.go).
	//
	// barrier: serve nothing in a view until every member is known to have
	// installed it. Until then a later view may be recovered without the
	// image this one starts from. Service sets it. heard is who has.
	barrier bool
	heard   map[string]bool
	// touched: a state was proposed or accepted in data, so the cells are
	// no longer exactly the image it started from.
	touched bool
	plan    Plan     // how data was installed, for members that ask later
	pages   []string // key order of the starting image, for copies
	// Directory sync (dirsync.go). giving: the database is closed while its
	// directory is pushed to another member. taking: the store is closed
	// while its directory is replaced, and this is what the replica reports
	// to have held meanwhile.
	giving   bool
	taking   *Report
	lastSync syncStats
	// lastSnapshot is what the last pre-copy this replica gave cost it
	// (precopy.go).
	lastSnapshot storesync.SnapshotStats
	// whileClosed, if set, runs while the database is closed for a
	// snapshot. Tests use it to make a snapshot take long.
	whileClosed func()
}

func NewReplica(incarnation string, drift time.Duration, now func() time.Time) (*Replica, error) {
	if incarnation == "" || drift < 0 || now == nil {
		return nil, errors.New("invalid replica identity, drift or clock")
	}
	return &Replica{wake: make(chan struct{}), failed: make(chan struct{}), id: incarnation, drift: drift, now: now}, nil
}

func copyRoster(v Roster) Roster {
	v.Members = maps.Clone(v.Members)
	v.Routes = maps.Clone(v.Routes)
	v.Tenure = maps.Clone(v.Tenure)
	return v
}

// Observe accepts a monotone RM snapshot. It pins the issuer deadline on
// first observation so ordinary renewals cannot postpone the handoff.
func (r *Replica) Observe(v Roster) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.observed != nil && !v.View.VersionGT(&r.observed.View) {
		return
	}
	v = copyRoster(v)
	r.observed = &v
}

func (r *Replica) Renew(g tube.OperatingLeaseRenewal) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if g.Vers.CzarLeaseUntilTm.IsZero() || g.Until.After(g.Vers.CzarLeaseUntilTm) {
		return
	}
	cmp := g.Vers.VersionCompare(&r.granted.Vers)
	if cmp > 0 {
		r.lapsed = time.Time{}
	}
	if cmp > 0 || cmp == 0 && g.Until.After(r.granted.Until) {
		r.granted = g
	}
}

// open reports whether this replica may serve under its current grant. Once
// a grant has been seen to expire the others may fence this replica out, so
// that grant stays expired even if the wall clock later steps backwards.
// Only a grant with a later deadline reopens the replica. Caller holds r.mu.
func (r *Replica) open() bool {
	if r.stopped || r.storeErr != nil || r.data == nil || r.observed == nil || !r.data.View.VersionEqual(&r.observed.View) ||
		!r.granted.Vers.VersionEqual(&r.data.View) || !r.granted.Until.After(r.lapsed) {
		return false
	}
	if !r.now().Before(r.granted.Until.Add(-r.drift)) {
		r.lapsed = r.granted.Until
		return false
	}
	return r.ready()
}

// ready reports whether every other member of the installed view is known to
// have installed it. Caller holds r.mu and has checked r.data.
func (r *Replica) ready() bool {
	return !r.barrier || len(r.heard) >= len(r.data.Members)-1
}

// greet records that member from has installed view, and reports whether
// this replica has. A member greets only after it has installed, so one
// exchange tells both sides.
func (r *Replica) greet(from string, view tube.RMVersionTuple) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.stopped || r.storeErr != nil || r.data == nil || from == r.id || r.data.Members[from] == "" ||
		!r.data.View.VersionEqual(&view) {
		return false
	}
	if !r.heard[from] {
		r.heard[from] = true
		r.notify()
	}
	return true
}

// unheard lists the members of the installed view that this replica has not
// heard from yet.
func (r *Replica) unheard() (v Roster, ids []string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.stopped || r.data == nil || !r.barrier || r.observed == nil || !r.data.View.VersionEqual(&r.observed.View) {
		return
	}
	for id := range r.data.Members {
		if id != r.id && !r.heard[id] {
			ids = append(ids, id)
		}
	}
	sort.Strings(ids)
	return *r.data, ids
}

// install makes the checkpoint this replica's state and starts its view.
// It never rolls a live replica back.
func (r *Replica) install(cp Checkpoint) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.installPlan(cp, Plan{})
}

// installPlan is install for a view change that was decided by plan. Caller
// holds r.mu.
func (r *Replica) installPlan(cp Checkpoint, plan Plan) error {
	v := cp.Roster
	if r.storeErr != nil {
		return r.storeErr
	}
	if r.stopped || r.giving || r.observed == nil || !v.View.VersionEqual(&r.observed.View) || !sameMembers(v, *r.observed) ||
		v.Members[r.id] == "" || r.data != nil && !v.View.VersionGT(&r.data.View) {
		return ErrUnavailable
	}
	cells := make(map[string]*cell, len(cp.Keys))
	for key, state := range cp.Keys {
		c := newCell()
		if !state.validFor(key) {
			return fmt.Errorf("invalid Hermes checkpoint state for key %q", key)
		}
		c.state = *state.clone()
		r.clock = max(r.clock, state.Clock)
		cells[key] = c
	}
	v = copyRoster(v)
	if r.disk != nil {
		if err := r.disk.install(r.id, v, r.cells, cells); err != nil {
			r.failStore(err)
			return r.storeErr
		}
	}
	r.cells = cells
	r.data = &v
	r.clock = max(r.clock, plan.Clock)
	r.plan, r.heard, r.touched, r.pages = plan, map[string]bool{}, false, nil
	r.notify()
	return nil
}

func sameMembers(a, b Roster) bool {
	if len(a.Members) != len(b.Members) {
		return false
	}
	for id, name := range a.Members {
		if name == "" || b.Members[id] != name {
			return false
		}
	}
	return true
}

func (r *Replica) cell(k string) *cell {
	c := r.cells[k]
	if c == nil {
		c = newCell()
		r.cells[k] = c
	}
	return c
}

// Try samples a leased local read or receipt. Pending work is driven by Tick.
// Service.Do binds retries across replicas to the original revision.
//
// The ID of a read names one invocation: it is the handle under which the
// replica parks the reply while the caller polls. Reusing it for a later read
// of the same key can collect a reply parked for the earlier one. Service.Do
// assigns its own handle to every read for that reason.
func (r *Replica) Try(q Request) (Result, bool, error) {
	return r.try(q, nil)
}

// reused reports an update ID that this replica already holds for a
// different pending command. Service.Do asks before it has a base revision,
// when try is not yet reachable.
func (r *Replica) reused(q Request) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if c := r.cells[q.Key]; c != nil {
		if prior, pending := c.pending[q.ID]; pending && !prior.Command.equal(q) {
			return reject("request ID %d reused", q.ID)
		}
	}
	return nil
}

func (r *Replica) try(q Request, base *uint64) (Result, bool, error) {
	if err := q.prepare(); err != nil {
		return Result{}, false, err
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.storeErr != nil {
		return Result{}, false, r.storeErr
	}
	if !r.open() {
		return Result{}, false, ErrUnavailable
	}
	c := r.cells[q.Key]
	if c == nil {
		if q.Kind == Read {
			// An untouched key is Valid at revision zero and absent.
			return Result{}, true, nil
		}
		c = r.cell(q.Key)
	}
	prior, pending := c.pending[q.ID]
	if pending && !prior.Command.equal(q) {
		return Result{}, false, reject("request ID %d reused", q.ID)
	}
	parked := c.receipts
	if q.Kind == Read {
		parked = c.reads
	}
	if got, ok := parked[q.ID]; ok {
		delete(parked, q.ID)
		return got.clone(), true, nil
	}
	if err, ok := c.refused[q.ID]; ok {
		delete(c.refused, q.ID)
		return Result{}, false, err
	}
	if q.Kind == Read {
		if c.valid {
			got := Result{Before: c.state.Value}
			if r.disk != nil {
				value, err := r.disk.read(q.Key, c.state.Value)
				if err != nil {
					r.failStore(err)
					return Result{}, false, r.storeErr
				}
				if !r.open() {
					return Result{}, false, ErrUnavailable
				}
				got.Before = value
			}
			return got.clone(), true, nil
		}
	} else if c.valid {
		if got, ok := c.state.receipt(q.ID); ok {
			return got.clone(), true, nil
		}
		if base != nil && *base != c.state.Revision {
			if *base > c.state.Revision {
				return Result{}, false, ErrUnavailable
			}
			if c.state.Revision-*base == 1 {
				return Result{}, false, errConflict
			}
			return Result{}, false, ErrOutcomeUnknown
		}
	}
	if !pending {
		c.pending[q.ID] = PeerRequest{Command: q.clone(), Revision: base}
	}
	return Result{}, false, nil
}

func (r *Replica) packet(c *cell, key, to string, kind MessageKind) Message {
	m := Message{View: r.data.View, Key: key, From: r.id, To: to, Kind: kind, Tag: c.tag}
	if kind == Invalidate {
		m.State = c.state.clone()
	}
	return m
}

func (r *Replica) broadcast(c *cell, key string, kind MessageKind) []Message {
	out := make([]Message, 0, len(r.data.Members)-1)
	for id := range r.data.Members {
		if id != r.id {
			out = append(out, r.packet(c, key, id, kind))
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].To < out[j].To })
	return out
}

// installVotes merges direct ACKs that arrived before the INV for t.
func (c *cell) installVotes(t Tag, self string) {
	c.acks = c.early[t]
	if c.acks == nil {
		c.acks = make(map[string]bool)
	}
	c.acks[self] = true
	for tag := range c.early {
		if !tag.after(t) {
			delete(c.early, tag)
		}
	}
}

func (r *Replica) drive(c *cell, key string) []Message {
	if c.valid {
		c.drain()
		var chosen Request
		found := false
		for _, q := range c.pending {
			if q.Revision != nil && *q.Revision != c.state.Revision {
				continue
			}
			if !found || q.Command.ID < chosen.ID {
				chosen = q.Command
				found = true
			}
		}
		if !found {
			return nil
		}
		if c.tag.Round == math.MaxUint64 || c.state.Revision == math.MaxUint64 {
			return r.refuse(c, chosen.ID, "Hermes round or revision space is exhausted for key %q", key)
		}
		var version tube.HLC
		conditional := chosen.Kind.isCAS()
		swapped := conditional && chosen.matches(c.state.Value)
		if !conditional || swapped {
			if r.clock == math.MaxInt64 {
				return r.refuse(c, chosen.ID, "Hermes write clock is exhausted")
			}
			var observed tube.HLC
			if chosen.Write != nil {
				observed = chosen.Write.Hlc
			}
			if !conditional && chosen.Expect != nil {
				observed = max(observed, chosen.Expect.Hlc)
			}
			version = r.clock.ReceiveMessageWithHLC(observed)
		}
		value, reply := chosen.apply(c.state.Value, version, swapped)
		c.state = KeyState{Value: value, Clock: max(c.state.Clock, version), ID: chosen.ID, Revision: c.state.Revision + 1, Reply: reply}
		r.touched = true
		if !r.persist(key, &c.state) {
			return nil
		}
		c.tag = Tag{c.tag.Round + 1, r.id}
		c.installVotes(c.tag, r.id)
		c.valid = false
		if !r.open() {
			return nil
		}
	}
	if len(c.acks) == len(r.data.Members) {
		r.validated(c)
		return r.broadcast(c, key, Validate)
	}
	return r.broadcast(c, key, Invalidate)
}

// Tick always retries stalled invalidations, including at followers.
func (r *Replica) Tick() []Message {
	r.mu.Lock()
	defer r.mu.Unlock()
	var keys []string
	for k := range r.cells {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	var out []Message
	for _, k := range keys {
		if !r.open() {
			break
		}
		c := r.cells[k]
		if c.idle() {
			delete(r.cells, k)
			continue
		}
		out = append(out, r.drive(c, k)...)
	}
	return out
}

func (r *Replica) Deliver(m Message) []Message {
	r.mu.Lock()
	defer r.mu.Unlock()
	if !r.open() || m.To != r.id || m.From == r.id || r.data.Members[m.From] == "" ||
		!m.View.VersionEqual(&r.data.View) {
		return nil
	}
	c := r.cells[m.Key]
	if c == nil {
		if m.Kind == Validate {
			return nil // nothing is installed here to validate
		}
		c = r.cell(m.Key)
	}
	out := r.receive(c, m)
	if c.valid && len(c.pending) > 0 && r.open() {
		out = append(out, r.drive(c, m.Key)...)
	}
	return out
}

func (r *Replica) receive(c *cell, m Message) []Message {
	switch m.Kind {
	case Invalidate:
		if m.Tag.after(c.tag) {
			if m.Tag.Round == 0 || r.data.Members[m.Tag.Origin] == "" || !m.State.validFor(m.Key) {
				return nil
			}
			c.state = *m.State.clone()
			r.touched = true
			r.clock = max(r.clock, c.state.Clock)
			if !r.persist(m.Key, &c.state) {
				return nil
			}
			c.tag = m.Tag
			c.valid = false
			c.installVotes(c.tag, r.id)
			if !r.open() {
				return nil
			}
		}
		if c.tag == m.Tag {
			// Every INV sender already accepted this candidate. Forward
			// our own vote directly to all peers, including the origin.
			out := r.broadcast(c, m.Key, Acknowledge)
			if !c.valid {
				c.acks[m.From] = true
				if len(c.acks) == len(r.data.Members) {
					out = append(out, r.drive(c, m.Key)...)
				}
			}
			return out
		}
		return []Message{r.packet(c, m.Key, m.From, Invalidate)}
	case Acknowledge:
		if m.Tag.after(c.tag) && r.data.Members[m.Tag.Origin] != "" {
			if c.early == nil {
				c.early = make(map[Tag]map[string]bool)
			}
			if c.early[m.Tag] == nil {
				c.early[m.Tag] = make(map[string]bool)
			}
			c.early[m.Tag][m.From] = true
			return nil
		}
		if !c.valid && c.tag == m.Tag {
			c.acks[m.From] = true
			if len(c.acks) == len(r.data.Members) {
				return r.drive(c, m.Key)
			}
		}
	case Validate:
		if c.tag == m.Tag && !c.valid {
			r.validated(c)
		}
	}
	return nil
}

func (r *Replica) changed() <-chan struct{} {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.wake
}

func (r *Replica) notify() {
	close(r.wake)
	r.wake = make(chan struct{})
}

func (r *Replica) admit(key string) []Message {
	r.mu.Lock()
	defer r.mu.Unlock()
	if !r.open() {
		return nil
	}
	c := r.cells[key]
	if c == nil || !c.valid {
		return nil
	}
	return r.drive(c, key)
}
