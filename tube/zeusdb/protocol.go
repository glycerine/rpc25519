package zeusdb

import (
	"cmp"
	"errors"
	"maps"
	"math"
	"slices"
	"strings"

	"github.com/glycerine/rpc25519/tube"
)

const window = 8

// Each ownership generation has three ordered directives. Freeze drains
// the old owners, grant reserves the requester, release reopens admission.
const (
	released uint64 = iota
	frozen
	granted
	phases
)

func generation(mark uint64) uint64 {
	if mark%phases == granted {
		return mark/phases + 1
	}
	return mark / phases
}

var ErrUnavailable = errors.New("ZeusDB has no active leased view")
var ErrOutcomeUnknown = errors.New("ZeusDB transaction outcome unknown")

type Roster struct {
	View            tube.RMVersionTuple
	Members, Routes map[string]string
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

// Checkpoint is the image a view starts from, as one member installs it.
// It never leaves the member: recovery agrees on a Plan, and each member
// derives the image from its own store or copies it from a peer.
type Checkpoint struct {
	Roster Roster
	Keys   map[string]*Value
	Clock  tube.HLC
}
type Change struct {
	Key   string
	Value *Value
}
type Slot struct {
	Origin          string
	Seq, Generation uint64
	Patch           []Change
	Clock           tube.HLC
}
type Ticket struct {
	Origin string
	Seq    uint64
	Keys   []string
	// ReadOnly marks a blocked snapshot read. Its grant reserves a turn on
	// the drained store and leaves write ownership where it was.
	ReadOnly bool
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
	clock                       tube.HLC // highest accepted write HLC, including deleted records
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
	staged                      []Slot // issued in this pass, applied in memory, not yet durable
	queue                       []*call
	nextTicket, mark, directive uint64
	grant, afterGrant           Ticket
	requests                    []Ticket
	completed                   map[string]uint64
	disk                        *replicaStore
	err                         error
	leased                      func() bool
	// barrier holds back every answer and every new slot until this member
	// has heard from all the others in this view. A packet in a view comes
	// only from a member that has installed it, so past the barrier the
	// image this view started from is durable at every member. Until then
	// a later view may still be recovered without it. Service sets it.
	barrier bool
}

func newMachine(id string, cp Checkpoint, disk *replicaStore, leased func() bool) *machine {
	keys := make(map[string]*Value, len(cp.Keys))
	clock := cp.Clock
	for key, value := range cp.Keys {
		keys[key] = value
		clock = max(clock, value.Hlc)
	}
	return newMachineOver(id, cp.Roster, clock, keys, disk, leased)
}

// newMachineOver starts a view on a record map that the machine takes over.
// clock is at least the version of every record in it.
func newMachineOver(id string, roster Roster, clock tube.HLC, keys map[string]*Value, disk *replicaStore, leased func() bool) *machine {
	ids := slices.Sorted(maps.Keys(roster.Members))
	if keys == nil {
		keys = map[string]*Value{}
	}
	return &machine{
		clock: clock, id: id, driver: ids[0], roster: roster, ids: ids, disk: disk, leased: leased,
		keys: keys, stamp: make(map[string]position),
		owners: make(map[string]string), seen: make(map[string]uint64), val: make(map[string]uint64),
		journal: make(map[string]map[uint64]Slot), peers: make(map[string]Packet), completed: make(map[string]uint64),
	}
}

// ready reports whether this member has heard from every other member in
// this view. See machine.barrier.
func (m *machine) ready() bool {
	return !m.barrier || len(m.peers) == len(m.ids)-1
}

// pristine reports whether this member still holds exactly the image the
// view started from: it has accepted no slot and issued none.
func (m *machine) pristine() bool {
	return len(m.seen) == 0 && len(m.staged) == 0 && len(m.slots) == 0
}

// image is what replicaStore.snapshot would read back from this machine's
// disk: every accepted record, the last accepted sequence of each origin,
// the accepted slots not yet validated, and the accepted clock. A RAM-only
// replica serves it once the machine has been deposed.
func (m *machine) image(full bool) Snapshot {
	snap := Snapshot{Clock: m.clock, Seen: maps.Clone(m.seen)}
	for _, slots := range m.journal {
		for _, s := range slots {
			snap.Pending = append(snap.Pending, s)
		}
	}
	slices.SortFunc(snap.Pending, func(a, b Slot) int {
		if a.Origin != b.Origin {
			return strings.Compare(a.Origin, b.Origin)
		}
		return cmp.Compare(a.Seq, b.Seq)
	})
	if full {
		snap.Keys = maps.Clone(m.keys)
	}
	return snap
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

// install accepts slots from another origin: durable first, then visible in
// memory, all of them or none.
func (m *machine) install(slots ...Slot) bool {
	if len(slots) == 0 {
		return true
	}
	if m.disk != nil {
		if err := m.disk.accept(slots...); err != nil {
			m.err = err
			return false
		}
	}
	for _, s := range slots {
		m.apply(s)
	}
	return true
}

// apply makes an accepted slot this member's speculative state.
func (m *machine) apply(s Slot) {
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
	m.clock = max(m.clock, s.Clock)
	m.seen[s.Origin] = s.Seq
}

// commit makes the slots this member issued in the current pass durable in
// one transaction. A later call in the pass was evaluated on top of an
// earlier one, so they are applied in memory as they are issued and written
// together here, before any of them can leave this member or count toward
// its own acceptance. If the write fails the machine is dead: m.err stops
// every path that could expose them.
func (m *machine) commit() bool {
	staged := m.staged
	m.staged = nil
	if len(staged) == 0 || m.disk == nil {
		return true
	}
	if err := m.disk.accept(staged...); err != nil {
		m.err = err
		return false
	}
	return true
}
func (m *machine) validate(origin string, hi uint64) bool {
	lo := m.val[origin]
	if hi <= lo {
		return true
	}
	if m.disk != nil {
		m.disk.retire(origin, lo, hi)
	}
	for seq := lo; seq < hi; {
		seq++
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
	version, err := c.tx.writeVersion(m.clock)
	if err != nil {
		c.result <- callResult{err: err}
		return
	}
	res, patch := evaluate(c.tx, c.keys, m.keys, version)
	if c.readOnly {
		m.answer(c, res)
		return
	}
	if m.seen[m.id] == math.MaxUint64 {
		m.err = errors.New("ZeusDB origin sequence exhausted")
		c.result <- callResult{err: m.err}
		return
	}
	if !res.Applied {
		version = 0
	}
	s := Slot{Clock: version, Origin: m.id, Seq: m.seen[m.id] + 1, Generation: generation(m.mark)}
	for _, k := range c.keys {
		s.Patch = append(s.Patch, Change{k, patch[k]})
	}
	m.apply(s)
	m.staged = append(m.staged, s)
	m.slots = append(m.slots, outstanding{s, c, res})
}
func (m *machine) remember(t Ticket) {
	if t.Seq == 0 || len(t.Keys) == 0 || t.Seq <= m.completed[t.Origin] {
		return
	}
	for _, waiting := range m.requests {
		if waiting.Origin == t.Origin {
			// A requester can use a grant before its release reaches everyone.
			// Retain its next request for admission when the old one retires.
			if m.grant.Origin == t.Origin && t.Seq > m.grant.Seq && m.afterGrant.Seq == 0 {
				m.afterGrant = t
			}
			return
		}
	}
	m.requests = append(m.requests, t)
}
func (m *machine) reached() uint64 {
	if m.mark%phases == frozen && len(m.slots) > 0 {
		return m.mark - 1
	}
	return m.mark
}
func (m *machine) handoff(step uint64, t Ticket) {
	if step != m.mark+1 || t.Seq == 0 || m.roster.Members[t.Origin] == "" {
		return
	}
	if step%phases == granted {
		if m.mark%phases != frozen || len(m.slots) != 0 {
			return
		}
		if t.Origin == m.id && (len(m.queue) == 0 || m.queue[0].ticket != t.Seq || !slices.Equal(m.queue[0].keys, t.Keys)) {
			return
		}
		if !t.ReadOnly {
			for _, k := range t.Keys {
				m.owners[k] = t.Origin
			}
		}
	}
	m.mark = step
	if step%phases == granted && t.Origin == m.id {
		c := m.queue[0]
		m.queue = slices.Delete(m.queue, 0, 1)
		m.issue(c)
		m.commit()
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
	if m.directive%phases == released {
		if m.grant.Seq != 0 {
			m.completed[m.grant.Origin] = m.grant.Seq
			m.requests = slices.Delete(m.requests, 0, 1)
			m.grant = Ticket{}
			m.remember(m.afterGrant)
			m.afterGrant = Ticket{}
		}
		if len(m.requests) == 0 {
			return
		}
		m.grant = m.requests[0]
	}
	if m.directive == math.MaxUint64 {
		m.err = errors.New("ZeusDB ownership generation exhausted")
		return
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
	m.admit()
	if m.id == m.driver && m.err == nil {
		before := m.mark
		m.remember(m.request())
		m.advanceDirectory()
		if m.mark != before && m.err == nil {
			// The driver reaches each phase here, after its own admission
			// pass. Give a call that was waiting for the release its turn.
			m.admit()
			m.remember(m.request())
		}
	}
}

// admit starts queued calls in FIFO order. Only a call that cannot run at
// this member takes an ownership ticket: a write whose footprint it does not
// own, or a read behind an unvalidated write. A write this member already
// owns waits here for the release or for a free slot, and a read of a
// validated footprint is sampled in any ownership phase.
func (m *machine) admit() {
	if !m.ready() {
		return // nothing is answered or issued behind the barrier
	}
	for len(m.queue) > 0 && m.leased() && m.err == nil {
		c := m.queue[0]
		if c.ticket != 0 {
			break
		}
		canRun := m.readable(c.keys)
		if !c.readOnly {
			canRun = m.owns(m.id, c.keys)
			if canRun && (m.mark%phases != released || len(m.slots) >= window) {
				// Every member passes through the released step, and
				// validation receipts free capacity at this owner.
				break
			}
		}
		if !canRun {
			if m.nextTicket == math.MaxUint64 {
				m.err = errors.New("ZeusDB ownership ticket sequence exhausted")
				return
			}
			m.nextTicket++
			c.ticket = m.nextTicket
			break
		}
		m.queue = slices.Delete(m.queue, 0, 1)
		m.issue(c)
	}
	m.commit()
}
func (m *machine) request() Ticket {
	if len(m.queue) > 0 && m.queue[0].ticket != 0 {
		c := m.queue[0]
		return Ticket{Origin: m.id, Seq: c.ticket, Keys: c.keys, ReadOnly: c.readOnly}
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
	durable := m.seen[m.id] - uint64(len(m.staged))
	for _, s := range m.slots {
		if s.slot.Seq > m.peers[to].Accepted && s.slot.Seq <= durable {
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
	var batch []Slot
	next := m.seen[p.From]
	for _, s := range p.Slots {
		if s.Origin != p.From || s.Seq != next+1 || s.Generation != generation(m.mark) {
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
		batch = append(batch, s)
		next = s.Seq
	}
	if !m.install(batch...) {
		return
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
