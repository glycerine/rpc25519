// Package revamp implements a single-key, all-member Hermes RMW protocol.
// Calls with the same key and ID must describe the same immutable request.
package revamp

import (
	"errors"
	"fmt"
	"math"
	"math/big"
	"slices"
	"sort"
	"sync"
	"time"

	"github.com/glycerine/rpc25519/tube"
)

type Kind uint8

const (
	Read Kind = iota
	Put
	CAS
	// FetchAdd treats byte strings as unsigned big-endian integers. Missing
	// and empty inputs have magnitude zero. The sum has minimal encoding.
	FetchAdd
)

// Value distinguishes a missing key from a present, possibly empty byte string.
type Value struct {
	Present bool
	Data    string
}

func Bytes(v string) Value { return Value{true, v} }

type Request struct {
	Key           string
	ID            uint64
	Kind          Kind
	Expect, Write Value
}

type Result struct {
	Before  Value
	Swapped bool
}

func (q Request) check() error {
	if q.Kind > FetchAdd || !q.Expect.Present && q.Expect.Data != "" || !q.Write.Present && q.Write.Data != "" {
		return errors.New("invalid register command")
	}
	return nil
}

func apply(q Request, before Value) (Value, Result) {
	out := Result{Before: before}
	switch q.Kind {
	case Put:
		return q.Write, out
	case FetchAdd:
		sum := new(big.Int).SetBytes([]byte(before.Data))
		sum.Add(sum, new(big.Int).SetBytes([]byte(q.Write.Data)))
		return Bytes(string(sum.Bytes())), out
	case CAS:
		out.Swapped = before == q.Expect
		if out.Swapped {
			return q.Write, out
		}
	}
	return before, out
}

type Tag struct {
	Round  uint64
	Origin string
}

func (t Tag) after(b Tag) bool {
	return t.Round > b.Round || t.Round == b.Round && t.Origin > b.Origin
}

type MessageKind uint8

const (
	Invalidate MessageKind = iota
	Acknowledge
	Validate
)

// Log is in execution order. Every published slice is immutable.
type Message struct {
	View          tube.RMVersionTuple
	From, To, Key string
	Kind          MessageKind
	Tag           Tag
	Log           []Request
}

type Roster struct {
	View    tube.RMVersionTuple
	Members map[string]string // Tube incarnation -> routing name
}

type Checkpoint struct {
	Roster Roster
	Keys   map[string][]Request
}

type cell struct {
	tag      Tag
	valid    bool
	log      []Request
	value    Value
	receipts map[uint64]Result
	acks     map[string]bool
	early    map[Tag]map[string]bool
	pending  map[uint64]Request
	answers  map[uint64]Result
}

func newCell(log []Request) *cell {
	c := &cell{valid: true, pending: make(map[uint64]Request), answers: make(map[uint64]Result)}
	c.load(log)
	return c
}

func (c *cell) load(log []Request) {
	c.log = slices.Clone(log)
	c.value = Value{}
	c.receipts = make(map[uint64]Result, len(log))
	for _, q := range log {
		var r Result
		c.value, r = apply(q, c.value)
		c.receipts[q.ID] = r
	}
}

// drain runs whenever a value becomes readable, before admitting another
// proposal. This matters when a replica only briefly visits Valid.
func (c *cell) drain() {
	for id, q := range c.pending {
		if q.Kind == Read {
			c.answers[id] = Result{Before: c.value}
			delete(c.pending, id)
		} else if got, ok := c.receipts[id]; ok {
			c.answers[id] = got
			delete(c.pending, id)
		}
	}
}

var ErrUnavailable = errors.New("replica has no active leased data view")

// Replica serializes membership, application calls, timers and deliveries.
// Incarnation must be the local Tube peer ID and must change on restart.
type Replica struct {
	mu       sync.Mutex
	wake     chan struct{}
	id       string
	now      func() time.Time
	drift    time.Duration
	observed *Roster
	data     *Roster
	granted  tube.OperatingLeaseRenewal
	cells    map[string]*cell
}

func NewReplica(incarnation string, drift time.Duration, now func() time.Time) (*Replica, error) {
	if incarnation == "" || drift < 0 || now == nil {
		return nil, errors.New("invalid replica identity, drift or clock")
	}
	return &Replica{wake: make(chan struct{}), id: incarnation, drift: drift, now: now}, nil
}

func copyRoster(v Roster) Roster {
	m := make(map[string]string, len(v.Members))
	for id, name := range v.Members {
		m[id] = name
	}
	return Roster{v.View, m}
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
	return r.data != nil && r.observed != nil && r.data.View.VersionEqual(&r.observed.View) &&
		r.granted.Vers.VersionEqual(&r.data.View) && r.now().Before(r.granted.Until.Add(-r.drift))
}

// install takes only an activation selected by the Tube manifest store.
// Repeated reads of the same manifest must never roll a live replica back.
func (r *Replica) install(cp Checkpoint) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	v := cp.Roster
	if r.observed == nil || !v.View.VersionEqual(&r.observed.View) || !sameMembers(v, *r.observed) ||
		v.Members[r.id] == "" || r.data != nil && !v.View.VersionGT(&r.data.View) {
		return false
	}
	cells := make(map[string]*cell, len(cp.Keys))
	for key, log := range cp.Keys {
		cells[key] = newCell(log)
	}
	r.cells = cells
	v = copyRoster(v)
	r.data = &v
	r.notify()
	return true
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
		c = newCell(nil)
		r.cells[k] = c
	}
	return c
}

// Try samples a leased local read or receipt. Pending work is driven by Tick.
// A live client repeats Try with the same request across the current roster.
func (r *Replica) Try(q Request) (Result, bool, error) {
	if err := q.check(); err != nil {
		return Result{}, false, err
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if !r.open() {
		return Result{}, false, ErrUnavailable
	}
	c := r.cell(q.Key)
	if prior, ok := c.pending[q.ID]; ok && prior != q {
		return Result{}, false, fmt.Errorf("request ID %d reused", q.ID)
	}
	if got, ok := c.answers[q.ID]; ok {
		return got, true, nil
	}
	if q.Kind == Read {
		if c.valid {
			got := Result{Before: c.value}
			c.answers[q.ID] = got
			return got, true, nil
		}
	} else if c.valid {
		if got, ok := c.receipts[q.ID]; ok {
			c.answers[q.ID] = got
			return got, true, nil
		}
	}
	c.pending[q.ID] = q
	return Result{}, false, nil
}

func (r *Replica) packet(c *cell, key, to string, kind MessageKind) Message {
	m := Message{View: r.data.View, Key: key, From: r.id, To: to, Kind: kind, Tag: c.tag}
	if kind == Invalidate {
		m.Log = slices.Clone(c.log)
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
			if !found || q.ID < chosen.ID {
				chosen = q
				found = true
			}
		}
		if !found || c.tag.Round == math.MaxUint64 {
			return nil
		}
		c.log = append(slices.Clip(c.log), chosen)
		c.value, c.receipts[chosen.ID] = apply(chosen, c.value)
		c.tag = Tag{c.tag.Round + 1, r.id}
		c.installVotes(c.tag, r.id)
		c.valid = false
	}
	if len(c.acks) == len(r.data.Members) {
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
			if m.Tag.Round == 0 || r.data.Members[m.Tag.Origin] == "" || len(m.Log) == 0 {
				return nil
			}
			c.load(m.Log)
			c.tag = m.Tag
			c.valid = false
			c.installVotes(c.tag, r.id)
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
