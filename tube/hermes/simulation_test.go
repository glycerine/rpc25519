package hermes

import (
	"context"
	"errors"
	"fmt"
	"math/big"
	"math/rand"
	"os"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	porc "github.com/glycerine/porcupine"
	"github.com/glycerine/rpc25519/tube"
)

type pendingCall struct {
	base *uint64
	q    Request
	call int64
}
type simGrant struct {
	to string
	g  tube.OperatingLeaseRenewal
}

type simulation struct {
	*fixture
	t       *testing.T
	rng     *rand.Rand
	peers   []string
	down    map[string]bool
	blocked [2]string
	wire    []Message
	grants  []simGrant
	views   []Roster
	users   [5]*pendingCall
	ops     []porc.Operation
	serial  int64
	trace   strings.Builder
}

func (s *simulation) event(format string, args ...any) {
	s.serial++
	fmt.Fprintf(&s.trace, "%d ", s.serial)
	fmt.Fprintf(&s.trace, format, args...)
	s.trace.WriteByte('\n')
}

// Use a version a client actually saw. A concurrent write can make it stale.
func lastObserved(history []porc.Operation, key string) *Value {
	for i := len(history) - 1; i >= 0; i-- {
		if history[i].Input.(Request).Key == key {
			if got, ok := history[i].Output.(Result); ok {
				return got.Before
			}
		}
	}
	return nil
}

func (s *simulation) call(i int) {
	key := fmt.Sprint(s.rng.Intn(2))
	q := Request{Key: key, ID: uint64(s.serial + 1), Kind: Kind(s.rng.Intn(int(CAShlc) + 1))}
	q.Write = &Value{Key: q.Key, Value: []byte{byte(s.rng.Intn(4))}, Hlc: tube.HLC(q.ID), Vtyp: q.ID % 2}
	if q.Kind == CAShlc {
		q.Expect = lastObserved(s.ops, key)
	} else if s.rng.Intn(2) == 0 {
		q.Expect = &Value{Key: q.Key, Value: []byte{byte(s.rng.Intn(4))}, Hlc: tube.HLC(q.ID), Vtyp: q.ID % 2}
	}
	s.event("call client=%d req=%+v", i, q)
	s.users[i] = &pendingCall{q: q, call: s.serial}
}

func (s *simulation) try(i int, id string, lose bool) {
	u := s.users[i]
	if u == nil || s.down[id] {
		return
	}
	r := s.nodes[id]
	if u.q.Kind != Read && u.base == nil {
		rev, ok := r.revision(u.q.Key)
		if !ok {
			return
		}
		u.base = &rev
	}
	got, done, err := r.try(u.q, u.base)
	s.event("try %d at %s done=%t lost=%t", u.q.ID, id, done, lose)
	if err == nil && !done {
		s.wire = append(s.wire, r.admit(u.q.Key)...)
	}
	if lose {
		return
	}
	var output any = got
	switch {
	case errors.Is(err, errConflict):
		u.base = nil
		return
	case errors.Is(err, ErrOutcomeUnknown):
		output = unknownResult{}
	case err != nil || !done:
		return
	}
	s.ops = append(s.ops, porc.Operation{ClientId: i, Input: u.q, Call: u.call, Output: output, Return: s.serial})
	s.users[i] = nil
}

func (s *simulation) tick(id string) {
	if !s.down[id] {
		s.event("tick %s", id)
		s.wire = append(s.wire, s.nodes[id].Tick()...)
	}
}

func (s *simulation) deliver(fault bool) {
	if len(s.wire) == 0 {
		return
	}
	i := s.rng.Intn(len(s.wire))
	m := s.wire[i]
	// Duplicating a packet leaves its original copy in the network.
	if !fault || s.rng.Intn(8) != 0 {
		s.wire[i] = s.wire[len(s.wire)-1]
		s.wire = s.wire[:len(s.wire)-1]
	}
	lost := s.down[m.To] || s.blocked == [2]string{m.From, m.To} || fault && s.rng.Intn(8) == 0
	s.event("packet %s->%s kind=%d tag=%v view=%d lost=%t", m.From, m.To, m.Kind, m.Tag, m.View.WithinCzarVersion, lost)
	if !lost {
		s.wire = append(s.wire, s.nodes[m.To].Deliver(m)...)
	}
}

func (s *simulation) issue(id string) {
	if s.v.Members[id] == "" {
		return
	}
	v := s.v.View
	v.CzarLeaseUntilTm = s.now.Add(15 * time.Millisecond)
	s.grants = append(s.grants, simGrant{id, tube.OperatingLeaseRenewal{Vers: v, Until: v.CzarLeaseUntilTm}})
}

func (s *simulation) reconcile(id string) {
	r := s.nodes[id]
	if s.down[id] {
		return
	}
	// Reports and image copies travel like any other traffic: a member that
	// is down or cut off from this one does not answer.
	var cut []string
	for other := range s.nodes {
		if s.down[other] || s.blocked == [2]string{other, id} {
			cut = append(cut, other)
		}
	}
	_ = r.reconcile(context.Background(), s.net(id, cut...))
	// The greetings that lift the view's barrier: nothing is served in a
	// view until every member is known to have installed it.
	v, unheard := r.unheard()
	for _, other := range unheard {
		if !slices.Contains(cut, other) && s.blocked != [2]string{id, other} && s.nodes[other].greet(id, v.View) {
			r.greet(other, v.View)
		}
	}
}

func (s *simulation) change() {
	prev := s.v
	s.v = copyRoster(prev)
	s.v.View.WithinCzarVersion++
	if s.rng.Intn(2) == 0 {
		s.v.View.CzarLeaseEpoch++
		s.v.View.WithinCzarVersion = 0
	}
	s.v.View.CzarLeaseUntilTm = s.now.Add(15 * time.Millisecond)
	// Name reuse with a fresh Tube identity. Leave the predecessor alive in
	// some scenarios so it can still receive delayed old packets and reads.
	ids := memberIDs(prev)
	idx := 1 + s.rng.Intn(len(ids)-1)
	old := ids[idx]
	name := s.v.Members[old]
	fresh := fmt.Sprintf("%s-%d", name, s.serial)
	delete(s.v.Members, old)
	s.v.Members[fresh] = name
	// The node never left the roster: its standing passes to the new
	// incarnation, which holds nothing and has to be given the image.
	s.v.Tenure[fresh] = Tenure{Epoch: s.v.Tenure[old].Epoch, Version: s.v.Tenure[old].Version}
	delete(s.v.Tenure, old)
	r, err := NewReplica(fresh, 0, func() time.Time { return s.now })
	if err != nil {
		s.t.Fatal(err)
	}
	r.barrier = true
	s.nodes[fresh] = r
	s.peers = append(s.peers, fresh)
	s.down[old] = s.rng.Intn(2) == 0
	s.views = append(s.views, s.v)
	s.event("replace %s with %s, old down=%t", old, fresh, s.down[old])
}

func (s *simulation) run(steps int) {
	for step := 0; step < steps; step++ {
		s.now = s.now.Add(time.Millisecond)
		if step > 0 && step%113 == 0 {
			s.change()
		}
		ids := memberIDs(s.v)
		id := ids[s.rng.Intn(len(ids))]
		if step%41 == 0 {
			s.blocked = [2]string{ids[s.rng.Intn(len(ids))], id}
			s.event("one-way partition %v", s.blocked)
		}
		if step%73 == 0 {
			j := ids[1+s.rng.Intn(len(ids)-1)]
			s.down[j] = !s.down[j]
			s.event("suspend/resume %s down=%t", j, s.down[j])
		}
		// Delayed snapshots and grants cross independently. A superseded
		// grant retains its original deadline.
		r := s.nodes[id]
		if !s.down[id] {
			v := s.v
			if s.rng.Intn(8) == 0 {
				v = s.views[s.rng.Intn(len(s.views))]
			}
			r.Observe(v)
			s.issue(id)
			if len(s.grants) > 0 {
				i := s.rng.Intn(len(s.grants))
				g := s.grants[i]
				if !s.down[g.to] {
					s.nodes[g.to].Renew(g.g)
				}
				if s.rng.Intn(5) != 0 {
					s.grants[i] = s.grants[len(s.grants)-1]
					s.grants = s.grants[:len(s.grants)-1]
				}
			}
			// One attempt in six does not happen at all.
			if s.rng.Intn(6) != 0 {
				s.reconcile(id)
			}
		}
		i := s.rng.Intn(len(s.users))
		if s.users[i] == nil {
			s.call(i)
		}
		dest := id
		if s.rng.Intn(6) == 0 {
			dest = s.peers[s.rng.Intn(len(s.peers))]
		}
		s.try(i, dest, s.rng.Intn(6) == 0)
		s.tick(id)
		for range 10 {
			s.deliver(true)
		}
	}
	s.t.Logf("before healing: %d completed calls, %d views announced, %d delayed packets", len(s.ops), len(s.views), len(s.wire))
	// End the fault suffix and exercise an actual completion deadline.
	s.now = s.now.Add(time.Second)
	s.blocked = [2]string{}
	s.down = map[string]bool{}
	for _, id := range s.peers {
		s.nodes[id].Observe(s.v)
	}
	ids := memberIDs(s.v)
	for cycle := 0; cycle < 100; cycle++ {
		for _, id := range ids {
			v := s.v.View
			v.CzarLeaseUntilTm = s.now.Add(time.Minute)
			s.nodes[id].Renew(tube.OperatingLeaseRenewal{Vers: v, Until: v.CzarLeaseUntilTm})
			s.reconcile(id)
			for i := range s.users {
				s.try(i, id, false)
			}
			s.tick(id)
		}
		for i := 0; len(s.wire) > 0 && i < 10000; i++ {
			s.deliver(false)
		}
		done := true
		for _, u := range s.users {
			if u != nil {
				done = false
			}
		}
		if done {
			return
		}
	}
	s.t.Fatalf("work did not drain after recovery\n%s", s.trace.String())
}

// The assigned version becomes observable through the next read or receipt.
// Until then the response must exceed the previous version and the caller's clock.
type registerState struct {
	present             bool
	data                string
	vtyp                uint64
	version, lowerBound tube.HLC
}

var completedRegisterModel = porc.Model{
	Init: func() any { return registerState{} },
	Step: func(state, input, output any) (bool, any) {
		prev, q, got := state.(registerState), input.(Request), output.(Result)
		v := got.Before
		if prev.present != (v != nil) {
			return false, prev
		}
		if v != nil {
			if v.Key != q.Key || v.Vtyp != prev.vtyp || string(v.Value) != prev.data ||
				v.Hlc <= prev.lowerBound || prev.version != 0 && v.Hlc != prev.version {
				return false, prev
			}
			prev.version = v.Hlc
		}
		match := q.Expect == nil && !prev.present
		if q.Expect != nil && prev.present {
			match = q.Expect.Vtyp == prev.vtyp && string(q.Expect.Value) == prev.data &&
				(q.Kind != CAShlc || q.Expect.Hlc == prev.version)
		}
		conditional := q.Kind == CAS || q.Kind == CAShlc
		success := conditional && match
		if got.Swapped != success {
			return false, prev
		}
		if q.Kind == Read || conditional && !success {
			return true, prev
		}

		return true, updatedRegister(prev, q)
	},
}

func updatedRegister(prev registerState, q Request) registerState {
	next := registerState{lowerBound: max(prev.lowerBound, prev.version)}
	if !q.Kind.isCAS() && q.Expect != nil {
		next.lowerBound = max(next.lowerBound, q.Expect.Hlc)
	}
	if q.Write != nil {
		next.present, next.data, next.vtyp = true, string(q.Write.Value), q.Write.Vtyp
		next.lowerBound = max(next.lowerBound, q.Write.Hlc)
	}
	if q.Kind == FetchAdd {
		delta, old := new(big.Int).SetBytes([]byte(next.data)), new(big.Int).SetBytes([]byte(prev.data))
		next.present, next.data = true, string(old.Add(old, delta).Bytes())
		if prev.present {
			next.vtyp = prev.vtyp
		}
	}
	return next
}

// A client that lost its reply and finds the receipt superseded can have
// taken effect zero or one time inside its invocation/return interval.
type unknownResult struct{}

var registerModel = (&porc.NondeterministicModel{
	Init: func() []any { return []any{registerState{}} },
	Step: func(state, input, output any) []any {
		if _, unknown := output.(unknownResult); !unknown {
			if ok, next := completedRegisterModel.Step(state, input, output); ok {
				return []any{next}
			}
			return nil
		}
		prev, q := state.(registerState), input.(Request)
		if q.Kind.isCAS() {
			if prev.present != (q.Expect != nil) {
				return []any{prev}
			}
			if expect := q.Expect; expect != nil {
				if expect.Vtyp != prev.vtyp || string(expect.Value) != prev.data {
					return []any{prev}
				}
				if q.Kind == CAShlc {
					if expect.Hlc <= prev.lowerBound || prev.version != 0 && expect.Hlc != prev.version {
						return []any{prev}
					}
					matched := prev
					matched.version = expect.Hlc
					return []any{prev, updatedRegister(matched, q)}
				}
			}
		}
		return []any{prev, updatedRegister(prev, q)}
	},
}).ToModel()

func runSeed(t *testing.T, seed int64, steps int) {
	t.Helper()
	ids := []string{"a", "b", "c", "d", "e"}
	f := newFixture(t, ids...)
	// All initial grants share the simulator's maximum lease duration.
	f.v.View.CzarLeaseUntilTm = f.now.Add(15 * time.Millisecond)
	for _, r := range f.nodes {
		r.barrier = true // as a Service sets it
		r.granted.Until = f.v.View.CzarLeaseUntilTm
	}
	s := &simulation{fixture: f, t: t, rng: rand.New(rand.NewSource(seed)), peers: slices.Clone(ids), down: map[string]bool{}, views: []Roster{f.v}}
	s.run(steps)
	for _, key := range []string{"0", "1"} {
		var history []porc.Operation
		for _, op := range s.ops {
			if op.Input.(Request).Key == key {
				history = append(history, op)
			}
		}
		if !porc.CheckOperations(registerModel, history) {
			t.Fatalf("nonlinearizable seed %d, history=%+v\n%s", seed, history, s.trace.String())
		}
	}
}
func TestFaultSchedules(t *testing.T) {
	start, count := 0, 24
	for _, v := range []struct {
		name  string
		value *int
	}{{"SCEN0", &start}, {"SCEN_BATCH", &count}} {
		if raw := os.Getenv(v.name); raw != "" {
			n, e := strconv.Atoi(raw)
			if e != nil || n < 0 {
				t.Fatalf("invalid %s", v.name)
			}
			*v.value = n
		}
	}
	for seed := start; seed < start+count; seed++ {
		t.Run(strconv.Itoa(seed), func(t *testing.T) { runSeed(t, int64(seed), 1000) })
	}
}
func FuzzFaultSchedule(f *testing.F) {
	for _, seed := range []int64{0, 7, 42, 810} {
		f.Add(seed)
	}
	f.Fuzz(func(t *testing.T, seed int64) { runSeed(t, seed, 1000) })
}
