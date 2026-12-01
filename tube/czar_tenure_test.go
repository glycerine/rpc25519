package tube

// Tenure is how the membership service vouches for a replica's continuity.
// A data plane that keeps no state of its own in Raft (ZeusDB) uses it to
// tell a replica whose disk is current from one that was out of the roster
// while others carried on. These tests pin the rules the czar follows.
//
//	go test -count=1 -run '^TestTenure' .

import (
	"context"
	"testing"
	"time"

	"github.com/glycerine/idem"
	rpc "github.com/glycerine/rpc25519"
)

func tenureCzar(t *testing.T) (*Czar, func(name, peerID string) *PingReply) {
	t.Helper()
	s := NewCzar("tenure", "czar", &TubeNode{}, 0)
	s.cState.Store(int32(AmCzar))
	s.members.CzarName = "czar"
	s.members.CzarDet = &PeerDetailPlus{Det: &PeerDetail{Name: "czar", PeerID: "czar-1"}}
	s.vers = &RMVersionTuple{CzarLeaseEpoch: 3, WithinCzarVersion: 4, CzarLeaseUntilTm: time.Now().Add(time.Minute)}
	ping := func(name, peerID string) *PingReply {
		t.Helper()
		hdr := &rpc.HDR{Nc: reviewConn{remote: reviewAddr("10.0.0.2:40001")}}
		rr := &pingReqReply{
			ctx: rpc.ContextWithHDR(context.Background(), hdr),
			// A member cannot award itself tenure: whatever it sends is ignored.
			args: &PeerDetailPlus{Det: &PeerDetail{Name: name, PeerID: peerID, URL: "tcp://10.0.0.2:7000"},
				TenureEpoch: 1, TenureVersion: 0, Founder: true},
			reply: &PingReply{},
			done:  idem.NewIdemCloseChan(),
		}
		s.handlePing(rr)
		if rr.err != nil {
			t.Fatal(rr.err)
		}
		return rr.reply
	}
	return s, ping
}

func tenureIn(t *testing.T, reply *PingReply, name string) tenure {
	t.Helper()
	det, ok := reply.Members.PeerNames.Get2(name)
	if !ok {
		t.Fatalf("%s is not in the roster", name)
	}
	return det.tenure()
}

// A name that joins has tenure from the view that admits it, whatever the
// member claimed for itself.
func TestTenure_NewNameStartsAtTheViewThatAdmitsIt(t *testing.T) {
	_, ping := tenureCzar(t)
	reply := ping("a", "a-1")
	if reply.Vers.WithinCzarVersion != 5 {
		t.Fatalf("setup: version %v", reply.Vers.Short())
	}
	if got, want := tenureIn(t, reply, "a"), (tenure{epoch: 3, version: 5}); got != want {
		t.Fatalf("tenure of a new member is %+v, want %+v", got, want)
	}
	// Heartbeats and other members' arrivals leave it alone.
	ping("b", "b-1")
	if got, want := tenureIn(t, ping("a", "a-1"), "a"), (tenure{epoch: 3, version: 5}); got != want {
		t.Fatalf("tenure moved to %+v on a heartbeat", got)
	}
}

// A restarted process is a new incarnation of the same node. The node never
// left the roster, so its tenure stands. Founder standing belongs to the
// incarnation that created the membership table and is not handed on.
func TestTenure_NamesakeKeepsTenureButNotFounder(t *testing.T) {
	s, ping := tenureCzar(t)
	ping("a", "a-1")
	det, _ := s.members.PeerNames.Get2("a")
	det.Founder = true // as if a-1 had founded the table and been inherited
	reply := ping("a", "a-2")
	if reply.Vers.WithinCzarVersion != 6 {
		t.Fatalf("setup: a new incarnation should change the view, got %v", reply.Vers.Short())
	}
	if got, want := tenureIn(t, reply, "a"), (tenure{epoch: 3, version: 5}); got != want {
		t.Fatalf("tenure of the node after a restart is %+v, want %+v", got, want)
	}
}

// A name that was dropped and comes back starts over, even with the same
// PeerID: views it was not in may have carried on without it.
func TestTenure_ReaddedNameStartsOver(t *testing.T) {
	s, ping := tenureCzar(t)
	ping("a", "a-1")
	// The czar drops a.
	gone := s.members.Clone()
	gone.PeerNames.Delkey("a")
	dropped := s.vers.Clone()
	dropped.WithinCzarVersion++
	if err := s.setVersUpcall(dropped, gone, "test: expel a"); err != nil {
		t.Fatal(err)
	}
	delete(s.heard, "a")
	reply := ping("a", "a-1")
	if got, want := tenureIn(t, reply, "a"), (tenure{epoch: 3, version: 7}); got != want {
		t.Fatalf("tenure after being dropped and admitted again is %+v, want %+v", got, want)
	}
}

// A candidate czar must take tenure from the list that was last written to
// the czar key, and from nowhere else. Its own memory of the roster can be
// stale: the old czar may have dropped a member, or the candidate itself,
// and carried on.
func TestTenure_ElectionInheritsFromTheRecordNotFromMemory(t *testing.T) {
	stamped := func(name, peerID string, tn tenure) *PeerDetailPlus {
		d := &PeerDetailPlus{Det: &PeerDetail{Name: name, PeerID: peerID}}
		d.setTenure(tn)
		return d
	}
	// What the old czar last wrote: itself, a and b. It had dropped c.
	record := &ReliableMembershipList{CzarName: "old", PeerNames: NewOmap[string, *PeerDetailPlus]()}
	record.CzarDet = stamped("old", "old-1", tenure{epoch: 1, version: 0, founder: true})
	record.PeerNames.Set("a", stamped("a", "a-1", tenure{epoch: 1, version: 2}))
	record.PeerNames.Set("b", stamped("b", "b-1", tenure{epoch: 2, version: 9}))

	// What candidate c remembers: everyone, itself included, with old stamps.
	mine := &ReliableMembershipList{CzarName: "c", PeerNames: NewOmap[string, *PeerDetailPlus]()}
	mine.CzarDet = stamped("c", "c-1", tenure{epoch: 1, version: 1})
	mine.PeerNames.Set("a", stamped("a", "a-2", tenure{epoch: 1, version: 1})) // a has restarted since
	mine.PeerNames.Set("b", stamped("b", "b-1", tenure{epoch: 1, version: 1}))
	mine.PeerNames.Set("d", stamped("d", "d-1", tenure{epoch: 1, version: 1}))

	inheritTenure(mine, record)
	if got := mine.CzarDet.tenure(); got != (tenure{}) {
		t.Fatalf("the candidate is not in the recorded list but kept tenure %+v", got)
	}
	if got, want := mustDet(t, mine, "a").tenure(), (tenure{epoch: 1, version: 2}); got != want {
		t.Fatalf("a: %+v, want the recorded %+v", got, want)
	}
	if got, want := mustDet(t, mine, "b").tenure(), (tenure{epoch: 2, version: 9}); got != want {
		t.Fatalf("b: %+v, want the recorded %+v", got, want)
	}
	if got := mustDet(t, mine, "d").tenure(); got != (tenure{}) {
		t.Fatalf("d is not in the recorded list but kept tenure %+v", got)
	}

	// Winning epoch 4 gives everyone without recorded tenure a fresh start.
	startTenure(mine, 4, 0)
	if got, want := mine.CzarDet.tenure(), (tenure{epoch: 4, version: 0}); got != want {
		t.Fatalf("candidate after winning: %+v, want %+v", got, want)
	}
	if got, want := mustDet(t, mine, "d").tenure(), (tenure{epoch: 4, version: 0}); got != want {
		t.Fatalf("d after the election: %+v, want %+v", got, want)
	}
	if got, want := mustDet(t, mine, "a").tenure(), (tenure{epoch: 1, version: 2}); got != want {
		t.Fatalf("a after the election: %+v, want %+v", got, want)
	}

	// The old czar's node restarts and wins the key back: the node's tenure
	// carries, the founder standing of its previous incarnation does not.
	again := &ReliableMembershipList{CzarName: "old", PeerNames: NewOmap[string, *PeerDetailPlus]()}
	again.CzarDet = stamped("old", "old-2", tenure{})
	inheritTenure(again, record)
	if got, want := again.CzarDet.tenure(), (tenure{epoch: 1, version: 0}); got != want {
		t.Fatalf("restarted czar node: %+v, want %+v", got, want)
	}
	// The same incarnation keeps it.
	same := &ReliableMembershipList{CzarName: "old", PeerNames: NewOmap[string, *PeerDetailPlus]()}
	same.CzarDet = stamped("old", "old-1", tenure{})
	inheritTenure(same, record)
	if got, want := same.CzarDet.tenure(), (tenure{epoch: 1, version: 0, founder: true}); got != want {
		t.Fatalf("same czar incarnation: %+v, want %+v", got, want)
	}
	// No record at all: nobody inherits anything.
	none := &ReliableMembershipList{CzarName: "c", PeerNames: NewOmap[string, *PeerDetailPlus]()}
	none.CzarDet = stamped("c", "c-1", tenure{epoch: 9, version: 9, founder: true})
	inheritTenure(none, nil)
	if got := none.CzarDet.tenure(); got != (tenure{}) {
		t.Fatalf("with no recorded list the candidate kept %+v", got)
	}
}

func mustDet(t *testing.T, list *ReliableMembershipList, name string) *PeerDetailPlus {
	t.Helper()
	det, ok := list.PeerNames.Get2(name)
	if !ok {
		t.Fatalf("%s missing", name)
	}
	return det
}

// Tenure travels with the list: through Clone and through the bytes written
// to the czar key and sent in ping replies.
func TestTenure_SurvivesCloneAndSerialization(t *testing.T) {
	list := &ReliableMembershipList{CzarName: "czar", PeerNames: NewOmap[string, *PeerDetailPlus]()}
	list.CzarDet = &PeerDetailPlus{Det: &PeerDetail{Name: "czar", PeerID: "czar-1"}}
	list.CzarDet.setTenure(tenure{epoch: 1, version: 0, founder: true})
	a := &PeerDetailPlus{Det: &PeerDetail{Name: "a", PeerID: "a-1"}}
	a.setTenure(tenure{epoch: 2, version: 3})
	list.PeerNames.Set("a", a)

	check := func(what string, got *ReliableMembershipList) {
		t.Helper()
		if tn := got.CzarDet.tenure(); tn != (tenure{epoch: 1, version: 0, founder: true}) {
			t.Fatalf("%s: czar tenure %+v", what, tn)
		}
		if tn := mustDet(t, got, "a").tenure(); tn != (tenure{epoch: 2, version: 3}) {
			t.Fatalf("%s: member tenure %+v", what, tn)
		}
	}
	check("clone", list.Clone())
	b, err := list.MarshalMsg(nil)
	if err != nil {
		t.Fatal(err)
	}
	back := &ReliableMembershipList{}
	if _, err := back.UnmarshalMsg(b); err != nil {
		t.Fatal(err)
	}
	check("round trip", back)
}

// Across a czar failover the survivors keep the tenure the old czar gave
// them, because the new czar takes it from the list on the czar key. A
// member that arrives afterwards starts with the view that admits it, and
// the first czar of a tablespace is its founder.
func TestTenure_SurvivesCzarFailover(t *testing.T) {
	onlyBubbled(t, func(t *testing.T) {
		c, _, _, _ := SetupTestCluster(t, 3, 0, 831)
		defer c.Close()

		mems := make([]*RMember, 3)
		for i := range mems {
			mems[i] = testStartOneMember(t, i, c.Cfg)
			if amCzar := <-mems[i].TestingAmCzarCh; amCzar != (i == 0) {
				t.Fatalf("member %d: czar=%v", i, amCzar)
			}
		}
		defer func() {
			for _, m := range mems {
				if m != nil {
					m.Czar.Halt.RequestStop()
					<-m.Czar.Halt.Done.Chan
				}
			}
		}()
		roster := func(m *RMember) (vers *RMVersionTuple, by map[string]tenure) {
			t.Helper()
			reply, err := m.Czar.inspect(context.Background())
			if err != nil {
				t.Fatal(err)
			}
			by = map[string]tenure{reply.Members.CzarName: reply.Members.CzarDet.tenure()}
			for name, det := range reply.Members.PeerNames.All() {
				by[name] = det.tenure()
			}
			return reply.Vers, by
		}
		settle := func(m *RMember, want int) (*RMVersionTuple, map[string]tenure) {
			t.Helper()
			for range 300 {
				vers, by := roster(m)
				known := 0
				for _, tn := range by {
					if tn.epoch > 0 {
						known++
					}
				}
				if len(by) == want && known == want && CzarState(m.Czar.cState.Load()) != UnknownCzarState {
					return vers, by
				}
				time.Sleep(100 * time.Millisecond)
			}
			vers, by := roster(m)
			t.Fatalf("%s never saw %d members with tenure: %v %+v", m.Czar.name, want, vers.Short(), by)
			return nil, nil
		}

		name := func(i int) string { return mems[i].Czar.name }
		_, before := settle(mems[2], 3)
		if tn := before[name(0)]; !tn.founder || tn.epoch != 1 || tn.version != 0 {
			t.Fatalf("the first czar of the tablespace has tenure %+v, want founder since (1, 0)", tn)
		}
		for i := 1; i < 3; i++ {
			if tn := before[name(i)]; tn.founder || tn.epoch != 1 || tn.version < 1 {
				t.Fatalf("member %d has tenure %+v under the first czar", i, tn)
			}
		}

		// Give the czar a lease renewal to record the full list, then stop it.
		time.Sleep(2 * time.Second)
		mems[0].Czar.Halt.RequestStop()
		<-mems[0].Czar.Halt.Done.Chan
		mems[0] = nil

		var vers *RMVersionTuple
		var after map[string]tenure
		for range 400 {
			vers, after = roster(mems[2])
			if vers.CzarLeaseEpoch > 1 && len(after) == 2 && CzarState(mems[2].Czar.cState.Load()) != UnknownCzarState {
				break
			}
			time.Sleep(100 * time.Millisecond)
		}
		if vers.CzarLeaseEpoch <= 1 || len(after) != 2 {
			t.Fatalf("no failover to a two-member roster: %v %+v", vers.Short(), after)
		}
		for i := 1; i < 3; i++ {
			if after[name(i)] != before[name(i)] {
				t.Fatalf("member %d had tenure %+v, and %+v after the czar failover", i, before[name(i)], after[name(i)])
			}
		}

		// A newcomer under the new czar.
		late := testStartOneMember(t, 3, c.Cfg)
		<-late.TestingAmCzarCh
		mems = append(mems, late)
		joined, with := settle(late, 3)
		tn := with[late.Czar.name]
		if tn.founder || tn.epoch != joined.CzarLeaseEpoch || tn.epoch <= 1 || tn.version < 1 {
			t.Fatalf("a member that joined at %v has tenure %+v", joined.Short(), tn)
		}
		for i := 1; i < 3; i++ {
			if with[name(i)] != before[name(i)] {
				t.Fatalf("member %d: tenure %+v changed to %+v when another member joined", i, before[name(i)], with[name(i)])
			}
		}
	})
}

// A czar node that restarts and wins the key back remembers nobody. It must
// start from the members on record, not alone: a view of the czar by itself
// is one that every other member has missed, and they would all lose their
// tenure for it.
func TestTenure_RestartedCzarKeepsTheMembersOnRecord(t *testing.T) {
	onlyBubbled(t, func(t *testing.T) {
		c, _, _, _ := SetupTestCluster(t, 3, 0, 832)
		defer c.Close()

		czar := testStartOneMember(t, 0, c.Cfg)
		<-czar.TestingAmCzarCh
		member := testStartOneMember(t, 1, c.Cfg)
		<-member.TestingAmCzarCh
		defer func() {
			member.Czar.Halt.RequestStop()
			<-member.Czar.Halt.Done.Chan
		}()
		tenureOf := func(m *RMember, name string) (tenure, *RMVersionTuple, int) {
			t.Helper()
			reply, err := m.Czar.inspect(context.Background())
			if err != nil {
				t.Fatal(err)
			}
			n := reply.Members.PeerNames.Len() + 1
			if reply.Members.CzarName == name {
				return reply.Members.CzarDet.tenure(), reply.Vers, n
			}
			det, ok := reply.Members.PeerNames.Get2(name)
			if !ok {
				return tenure{}, reply.Vers, n
			}
			return det.tenure(), reply.Vers, n
		}
		var before tenure
		for range 100 {
			if before, _, _ = tenureOf(member, member.Czar.name); before.epoch > 0 {
				break
			}
			time.Sleep(100 * time.Millisecond)
		}
		if before.epoch != 1 || before.version < 1 {
			t.Fatalf("setup: member tenure %+v", before)
		}
		time.Sleep(2 * time.Second) // a renewal records the two-member list

		// Stop the czar's process and start the same node again at once. The
		// member is busy elsewhere for a moment, so the restarted node wins.
		czarName := czar.Czar.name
		czar.Czar.Halt.RequestStop()
		<-czar.Czar.Halt.Done.Chan
		time.Sleep(time.Second)
		again := testStartOneMember(t, 0, c.Cfg)
		defer func() {
			again.Czar.Halt.RequestStop()
			<-again.Czar.Halt.Done.Chan
		}()
		if again.Czar.name != czarName {
			t.Fatalf("setup: restarted as %q, was %q", again.Czar.name, czarName)
		}
		<-again.TestingAmCzarCh

		// Whoever is czar now, the member's tenure must be what it was.
		var after tenure
		var vers *RMVersionTuple
		var size int
		for range 600 {
			after, vers, size = tenureOf(member, member.Czar.name)
			if vers != nil && vers.CzarLeaseEpoch > 1 && size == 2 && CzarState(member.Czar.cState.Load()) != UnknownCzarState && after.epoch > 0 {
				break
			}
			time.Sleep(100 * time.Millisecond)
		}
		if after != before {
			t.Fatalf("the member had tenure %+v; after the czar's node restarted it has %+v at %v with %d members",
				before, after, vers.Short(), size)
		}
	})
}
