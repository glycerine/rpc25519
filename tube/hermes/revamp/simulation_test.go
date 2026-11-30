package revamp

import (
	"context"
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
	store   memoryStore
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

func (s *simulation) call(i int) {
	key := fmt.Sprint(s.rng.Intn(2))
	q := Request{Key: key, ID: uint64(s.serial + 1), Kind: Kind(s.rng.Intn(4))}
	q.Write = Bytes(string([]byte{byte(s.rng.Intn(4))}))
	if s.rng.Intn(2) == 0 {
		q.Expect = Bytes(string([]byte{byte(s.rng.Intn(4))}))
	}
	s.event("call client=%d req=%+v", i, q)
	s.users[i] = &pendingCall{q, s.serial}
}

func (s *simulation) try(i int, id string, lose bool) {
	u := s.users[i]
	if u == nil || s.down[id] {
		return
	}
	r := s.nodes[id]
	got, done, err := r.Try(u.q)
	s.event("try %d at %s done=%t lost=%t", u.q.ID, id, done, lose)
	if err == nil && !done {
		s.wire = append(s.wire, r.admit(u.q.Key)...)
	}
	if err != nil || !done || lose {
		return
	}
	s.ops = append(s.ops, porc.Operation{ClientId: i, Input: u.q, Call: u.call, Output: got, Return: s.serial})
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
	fetch := func(_ context.Context, other, name string, v tube.RMVersionTuple) (SnapshotReply, error) {
		if s.down[other] || s.blocked == [2]string{other, id} {
			return SnapshotReply{}, ErrUnavailable
		}
		return s.nodes[other].snapshot(v), nil
	}
	_ = r.reconcile(context.Background(), &s.store, fetch)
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
	r, err := NewReplica(fresh, 0, func() time.Time { return s.now })
	if err != nil {
		s.t.Fatal(err)
	}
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
			s.store.fail = s.rng.Intn(6) == 0
			s.reconcile(id)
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
	s.t.Logf("before healing: %d completed calls, %d activated views, %d delayed packets", len(s.ops), s.store.version, len(s.wire))
	// End the fault suffix and exercise an actual completion deadline.
	s.now = s.now.Add(time.Second)
	s.blocked = [2]string{}
	s.down = map[string]bool{}
	s.store.fail = false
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

// This checker only consumes invocation/return intervals and external values.
var registerModel = porc.Model{
	Init: func() any { return Value{} },
	Step: func(state, input, output any) (bool, any) {
		prev, q, got := state.(Value), input.(Request), output.(Result)
		success := q.Kind == CAS && q.Expect == prev
		next := prev
		switch {
		case q.Kind == Put || success:
			next = q.Write
		case q.Kind == FetchAdd:
			a, b := new(big.Int), new(big.Int)
			a.SetBytes([]byte(prev.Data))
			b.SetBytes([]byte(q.Write.Data))
			next = Bytes(string(a.Add(a, b).Bytes()))
		}
		return got.Before == prev && got.Swapped == success, next
	},
}

func runSeed(t *testing.T, seed int64, steps int) {
	t.Helper()
	ids := []string{"a", "b", "c", "d", "e"}
	f := newFixture(t, ids...)
	// All initial grants share the simulator's maximum lease duration.
	f.v.View.CzarLeaseUntilTm = f.now.Add(15 * time.Millisecond)
	for _, r := range f.nodes {
		r.granted.Until = f.v.View.CzarLeaseUntilTm
	}
	s := &simulation{fixture: f, t: t, rng: rand.New(rand.NewSource(seed)), store: memoryStore{Checkpoint{Roster: f.v}, 1, false}, peers: slices.Clone(ids), down: map[string]bool{}, views: []Roster{f.v}}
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
