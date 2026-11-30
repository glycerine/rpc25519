package zeusdb

import (
	"errors"
	"maps"
	"slices"

	"github.com/glycerine/rpc25519/tube"
)

const window = 8

var ErrUnavailable = errors.New("ZeusDB has no active leased view")
var ErrOutcomeUnknown = errors.New("ZeusDB transaction outcome unknown")

type Roster struct {
	View            tube.RMVersionTuple
	Members, Routes map[string]string
}
type Checkpoint struct {
	Roster Roster
	Keys   map[string]*Value
}
type Change struct {
	Key   string
	Value *Value
}
type Slot struct {
	Origin          string
	Seq, Generation uint64
	Patch           []Change
}
type Ticket struct {
	Origin string
	Seq    uint64
	Keys   []string
}
type Packet struct {
	View     tube.RMVersionTuple
	From, To string
	// R-INV, cumulative R-ACK, R-VAL and cumulative validation receipt.
	Slots                          []Slot
	Accepted, Published, Validated uint64
	// The directory announces each phase until every recipient reports it.
	Directive, Reached uint64
	Grant, Request     Ticket
}
type callResult struct {
	res Result
	err error
}
type call struct {
	tx       Transaction
	keys     []string
	readOnly bool
	ticket   uint64
	result   chan callResult
}
type outstanding struct {
	slot   Slot
	client *call
	result Result
}
type position struct {
	origin string
	seq    uint64
}
type machine struct {
	id, driver                  string
	roster                      Roster
	ids                         []string
	keys                        map[string]*Value
	stamp                       map[string]position
	owners                      map[string]string
	seen, val                   map[string]uint64
	journal                     map[string]map[uint64]Slot
	peers                       map[string]Packet // only cumulative watermarks are retained
	slots                       []outstanding
	queue                       []*call
	nextTicket, mark, directive uint64
	grant                       Ticket
	requests                    []Ticket
	completed                   map[string]uint64
	disk                        *replicaStore
	err                         error
	leased                      func() bool
}

func newMachine(id string, cp Checkpoint, disk *replicaStore, leased func() bool) *machine {
	ids := slices.Sorted(maps.Keys(cp.Roster.Members))
	return &machine{id: id, driver: ids[0], roster: cp.Roster, ids: ids, keys: maps.Clone(cp.Keys), disk: disk, leased: leased,
		stamp: map[string]position{}, owners: map[string]string{}, seen: map[string]uint64{}, val: map[string]uint64{}, journal: map[string]map[uint64]Slot{}, peers: map[string]Packet{}, completed: map[string]uint64{}}
}
func (m *machine) owns(id string, keys []string) bool {
	for _, k := range keys {
		o := m.owners[k]
		if o == "" {
			o = m.driver
		}
		if o != id {
			return false
		}
	}
	return true
}
func (m *machine) readable(keys []string) bool {
	for _, k := range keys {
		p := m.stamp[k]
		if p.seq > m.val[p.origin] {
			return false
		}
	}
	return true
}
func (m *machine) answer(c *call, res Result) {
	if !m.leased() {
		c.result <- callResult{err: ErrOutcomeUnknown}
		return
	}
	c.result <- callResult{res: res}
}
func (m *machine) install(s Slot) bool {
	if m.disk != nil {
		if err := m.disk.accept(s); err != nil {
			m.err = err
			return false
		}
	}
	if m.journal[s.Origin] == nil {
		m.journal[s.Origin] = map[uint64]Slot{}
	}
	m.journal[s.Origin][s.Seq] = s
	for _, change := range s.Patch {
		k, v := change.Key, change.Value
		if v == nil {
			delete(m.keys, k)
		} else {
			m.keys[k] = v
		}
		m.stamp[k] = position{s.Origin, s.Seq}
	}
	m.seen[s.Origin] = s.Seq
	return true
}
func (m *machine) validate(origin string, hi uint64) bool {
	lo := m.val[origin]
	if hi <= lo {
		return true
	}
	if m.disk != nil {
		if err := m.disk.validate(origin, lo, hi); err != nil {
			m.err = err
			return false
		}
	}
	for seq := lo + 1; seq <= hi; seq++ {
		for _, change := range m.journal[origin][seq].Patch {
			key := change.Key
			if m.stamp[key] == (position{origin, seq}) {
				delete(m.stamp, key)
			}
		}
		delete(m.journal[origin], seq)
	}
	m.val[origin] = hi
	return true
}
func (m *machine) issue(c *call) {
	res, patch := evaluate(c.tx, c.keys, m.keys)
	if c.readOnly {
		m.answer(c, res)
		return
	}
	s := Slot{Origin: m.id, Seq: m.seen[m.id] + 1, Generation: (m.mark + 1) / 3}
	for _, k := range c.keys {
		s.Patch = append(s.Patch, Change{k, patch[k]})
	}
	if !m.install(s) {
		c.result <- callResult{err: m.err}
		return
	}
	m.slots = append(m.slots, outstanding{s, c, res})
}
func (m *machine) remember(t Ticket) {
	if t.Seq == 0 || len(t.Keys) == 0 || t.Seq <= m.completed[t.Origin] {
		return
	}
	for _, waiting := range m.requests {
		if waiting.Origin == t.Origin {
			return
		}
	}
	m.requests = append(m.requests, t)
}
func (m *machine) reached() uint64 {
	if m.mark%3 == 1 && len(m.slots) > 0 {
		return m.mark - 1
	}
	return m.mark
}
func (m *machine) handoff(step uint64, t Ticket) {
	if step != m.mark+1 || t.Seq == 0 || m.roster.Members[t.Origin] == "" {
		return
	}
	if step%3 == 2 {
		if m.mark%3 != 1 || len(m.slots) != 0 {
			return
		}
		if t.Origin == m.id && (len(m.queue) == 0 || m.queue[0].ticket != t.Seq || !slices.Equal(m.queue[0].keys, t.Keys)) {
			return
		}
		for _, k := range t.Keys {
			m.owners[k] = t.Origin
		}
	}
	m.mark = step
	if step%3 == 2 && t.Origin == m.id {
		c := m.queue[0]
		m.queue = slices.Delete(m.queue, 0, 1)
		m.issue(c)
	}
}
func (m *machine) advanceDirectory() {
	for _, id := range m.ids {
		reached := m.peers[id].Reached
		if id == m.id {
			reached = m.reached()
		}
		if reached < m.directive {
			return
		}
	}
	if m.directive%3 == 0 {
		if m.grant.Seq != 0 {
			m.completed[m.grant.Origin] = m.grant.Seq
			m.requests = slices.Delete(m.requests, 0, 1)
			m.grant = Ticket{}
		}
		if len(m.requests) == 0 {
			return
		}
		m.grant = m.requests[0]
	}
	m.directive++
	m.handoff(m.directive, m.grant)
}
func (m *machine) progress() {
	if m.err != nil || !m.leased() {
		return
	}
	// A local publication and its response must occur before any later
	// migration. Peers advertise durable contiguous install/VAL watermarks.
	installed, validated := m.seen[m.id], m.val[m.id]
	for _, id := range m.ids {
		if id != m.id {
			p := m.peers[id]
			installed = min(installed, p.Accepted)
			validated = min(validated, p.Validated)
		}
	}
	if installed > m.val[m.id] {
		if !m.validate(m.id, installed) {
			return
		}
		for i := range m.slots {
			s := &m.slots[i]
			if s.slot.Seq <= installed && s.client != nil {
				m.answer(s.client, s.result)
				s.client = nil
				s.result = Result{}
			}
		}
	}
	for len(m.slots) > 0 && m.slots[0].slot.Seq <= validated {
		m.slots = slices.Delete(m.slots, 0, 1)
	}
	for len(m.queue) > 0 && m.leased() && m.err == nil {
		c := m.queue[0]
		if c.ticket != 0 {
			break
		}
		if m.mark%3 != 0 || !(c.readOnly && m.readable(c.keys) || !c.readOnly && len(m.slots) < window && m.owns(m.id, c.keys)) {
			m.nextTicket++
			c.ticket = m.nextTicket
			break
		}
		m.queue = slices.Delete(m.queue, 0, 1)
		m.issue(c)
	}
	if m.id == m.driver && m.err == nil {
		m.remember(m.request())
		m.advanceDirectory()
	}
}
func (m *machine) request() Ticket {
	if len(m.queue) > 0 && m.queue[0].ticket != 0 {
		c := m.queue[0]
		return Ticket{m.id, c.ticket, c.keys}
	}
	return Ticket{}
}
func (m *machine) packet(to string) Packet {
	p := Packet{View: m.roster.View, From: m.id, To: to, Accepted: m.seen[to], Published: m.val[m.id], Validated: m.val[to], Reached: m.reached()}
	if to == m.driver {
		p.Request = m.request()
	}
	if m.id == m.driver {
		p.Directive, p.Grant = m.directive, m.grant
	}
	for _, s := range m.slots {
		if s.slot.Seq > m.peers[to].Accepted {
			p.Slots = append(p.Slots, s.slot)
		}
	}
	return p
}
func (m *machine) receive(p Packet) {
	if !m.leased() || m.err != nil || p.To != m.id || p.From == m.id || m.roster.Members[p.From] == "" || !m.roster.View.VersionEqual(&p.View) {
		return
	}
	old := m.peers[p.From]
	old.Accepted = max(old.Accepted, min(p.Accepted, m.seen[m.id]))
	old.Validated = max(old.Validated, min(p.Validated, m.val[m.id]))
	old.Reached = max(old.Reached, p.Reached)
	m.peers[p.From] = old
	if p.From == m.driver {
		m.handoff(p.Directive, p.Grant)
	}
	if m.id == m.driver && p.Request.Origin == p.From {
		m.remember(p.Request)
	}
	for _, s := range p.Slots {
		if s.Origin != p.From || s.Seq != m.seen[p.From]+1 || s.Generation != (m.mark+1)/3 {
			continue
		}
		valid := len(s.Patch) > 0
		for _, change := range s.Patch {
			if !m.owns(s.Origin, []string{change.Key}) {
				valid = false
				break
			}
		}
		if !valid {
			continue
		}
		if !m.install(s) {
			return
		}
	}
	if !m.validate(p.From, min(p.Published, m.seen[p.From])) {
		return
	}
	m.progress()
}
func (m *machine) abort(err error) {
	for _, c := range m.queue {
		c.result <- callResult{err: err}
	}
	for _, s := range m.slots {
		if s.client != nil {
			s.client.result <- callResult{err: ErrOutcomeUnknown}
		}
	}
	m.queue = nil
	m.slots = nil
}
