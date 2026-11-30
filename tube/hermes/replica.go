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

func (q *Request) prepare() error {
	if q.Kind > CAShlc {
		return errors.New("invalid register command")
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
			return fmt.Errorf("record key %q differs from request key %q", v.Key, q.Key)
		}
		if v != nil && v.Hlc == math.MaxInt64 {
			return errors.New("caller HLC has no successor")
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

func (entry LogEntry) swappedOnReplay(before *Value) bool {
	q := entry.Request
	if !q.Kind.isCAS() {
		return false
	}
	// A successful CAS has an origin-assigned HLC. Replay its recorded
	// decision even if the comparison rules have since changed.
	if entry.Hlc != 0 {
		return true
	}
	// Original string-only checkpoints also have unstamped successes. Their
	// records and expectations had zero HLC and type, including after import.
	return q.Kind == CAS && q.matches(before) && (before == nil ||
		before.Hlc == 0 && before.Vtyp == 0 && q.Expect.Hlc == 0)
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
	answers map[uint64]Result
}

func newCell() *cell {
	return &cell{valid: true, pending: make(map[uint64]PeerRequest), answers: make(map[uint64]Result)}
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

// replayLegacy is used only while importing pre-compaction databases and checkpoints.
func (s *KeyState) replayLegacy(entry LogEntry) {
	s.Value, s.Reply = entry.Request.apply(s.Value, entry.Hlc, entry.swappedOnReplay(s.Value))
	s.Clock = max(s.Clock, entry.Hlc)
	s.ID = entry.Request.ID
	s.Revision++
}

func (s *KeyState) receipt(id uint64) (Result, bool) {
	return s.Reply, s.Revision != 0 && s.ID == id
}

// drain runs whenever a value becomes readable, before admitting another
// proposal. This matters when a replica only briefly visits Valid.
func (c *cell) drain() {
	for id, q := range c.pending {
		if q.Command.Kind == Read {
			c.answers[id] = Result{Before: c.state.Value}
			delete(c.pending, id)
		} else if got, ok := c.state.receipt(id); ok {
			c.answers[id] = got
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
	cells    map[string]*cell
	disk     *replicaStore
	failed   chan struct{}
	storeErr error
	stopped  bool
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
	if cmp > 0 || cmp == 0 && g.Until.After(r.granted.Until) {
		r.granted = g
	}
}

func (r *Replica) open() bool {
	return !r.stopped && r.storeErr == nil && r.data != nil && r.observed != nil && r.data.View.VersionEqual(&r.observed.View) &&
		r.granted.Vers.VersionEqual(&r.data.View) && r.now().Before(r.granted.Until.Add(-r.drift))
}

// install takes only an activation selected by the Tube manifest store.
// Repeated reads of the same manifest must never roll a live replica back.
func (r *Replica) install(cp Checkpoint) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	v := cp.Roster
	if r.storeErr != nil {
		return r.storeErr
	}
	if r.stopped || r.observed == nil || !v.View.VersionEqual(&r.observed.View) || !sameMembers(v, *r.observed) ||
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
func (r *Replica) Try(q Request) (Result, bool, error) {
	return r.try(q, nil)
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
	c := r.cell(q.Key)
	prior, pending := c.pending[q.ID]
	if pending && !prior.Command.equal(q) {
		return Result{}, false, fmt.Errorf("request ID %d reused", q.ID)
	}
	if got, ok := c.answers[q.ID]; ok {
		delete(c.answers, q.ID)
		return got.clone(), true, nil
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
		if !found || c.tag.Round == math.MaxUint64 || c.state.Revision == math.MaxUint64 {
			return nil
		}
		var version tube.HLC
		conditional := chosen.Kind.isCAS()
		swapped := conditional && chosen.matches(c.state.Value)
		if !conditional || swapped {
			if r.clock == math.MaxInt64 {
				return nil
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
		clear(c.answers)
		c.valid = true
		r.notify()
		c.drain()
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
		out = append(out, r.drive(r.cells[k], k)...)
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
	c := r.cell(m.Key)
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
			clear(c.answers)
			c.valid = true
			r.notify()
			c.drain()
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
