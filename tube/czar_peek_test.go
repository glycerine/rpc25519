package tube

import (
	"context"
	"fmt"
	"testing"
	"time"
)

// A node that is not a member can read who the members are (PeekMembers),
// and reading does not make it one: the roster and its version stay as they
// were, so no data plane runs a view change on its account. A node that is
// about to join uses this to find a member to pre-copy from (storesync).
func Test816_peek_members_does_not_join(t *testing.T) {

	onlyBubbled(t, func(t *testing.T) {

		c, _, _, _ := SetupTestCluster(t, 3, 0, 816)
		defer c.Close()
		tableSpace := t.Name()

		peeks := 0
		peek := func() *ReliableMembershipList {
			t.Helper()
			cfg := *c.Cfg
			cfg.MyName = fmt.Sprintf("%v_visitor_%v", t.Name(), peeks)
			cfg.PeerServiceName = TUBE_CLIENT
			peeks++
			cli := NewTubeNode(cfg.MyName, &cfg)
			if err := cli.InitAndStart(); err != nil {
				t.Fatal(err)
			}
			defer cli.Close()
			ctx, canc := context.WithTimeout(context.Background(), 10*time.Second)
			defer canc()
			list, err := PeekMembers(ctx, cli, tableSpace)
			if err != nil {
				t.Fatal(err)
			}
			return list
		}

		// Nobody has ever been czar of this tablespace.
		if list := peek(); list != nil {
			t.Fatalf("members of a tablespace that does not exist: %v", list)
		}

		var mems []*RMember
		for i := range 2 {
			mem := testStartOneMember(t, i, c.Cfg)
			mems = append(mems, mem)
			if amCz := <-mem.TestingAmCzarCh; amCz != (i == 0) {
				t.Fatalf("member %v: am czar = %v", i, amCz)
			}
		}
		defer func() {
			for _, mem := range mems {
				mem.Czar.Halt.RequestStop()
				<-mem.Czar.Halt.Done.Chan
			}
		}()
		inspect := func() *PingReply {
			t.Helper()
			ctx, canc := context.WithTimeout(context.Background(), 10*time.Second)
			defer canc()
			reply, err := mems[0].Czar.inspect(ctx)
			if err != nil {
				t.Fatal(err)
			}
			return reply
		}
		for i := 0; inspect().Members.PeerNames.Len() != 1; i++ {
			if i > 200 {
				t.Fatal("the second member never reached the czar")
			}
			time.Sleep(100 * time.Millisecond)
		}

		// The czar writes its list to the czar key when it renews its lease,
		// so the record can be a renewal behind.
		var list *ReliableMembershipList
		for i := 0; ; i++ {
			list = peek()
			if list != nil && list.PeerNames != nil && list.PeerNames.Len() == 1 {
				break
			}
			if i > 100 {
				t.Fatalf("the czar key never listed both members: %v", list)
			}
			time.Sleep(200 * time.Millisecond)
		}
		before := inspect()

		// Both members are there, as they describe themselves.
		czar, other := mems[0].TubeClient().GetMyPeerDetail(), mems[1].TubeClient().GetMyPeerDetail()
		if list.CzarName != czar.Name || list.CzarDet == nil || list.CzarDet.Det.PeerID != czar.PeerID || list.CzarDet.Det.URL != czar.URL {
			t.Fatalf("the czar on record is %v; want %v", list.CzarDet, czar)
		}
		got, ok := list.PeerNames.Get2(other.Name)
		if !ok || got.Det.PeerID != other.PeerID || got.Det.URL != other.URL {
			t.Fatalf("the member on record is %v; want %v", got, other)
		}

		// Reading the list any number of times admits nobody and changes no
		// version. A ping from a new name would have done both.
		for range 3 {
			peek()
		}
		time.Sleep(3 * time.Second) // past a czar lease renewal and a member heartbeat
		after := inspect()
		if after.Members.PeerNames.Len() != 1 || !after.Vers.VersionEqual(before.Vers) {
			t.Fatalf("peeking changed the roster: %v members at %v, was %v", after.Members.PeerNames.Len()+1, after.Vers.Short(), before.Vers.Short())
		}
		for name := range after.Members.PeerNames.All() {
			if name != other.Name {
				t.Fatalf("%v is in the roster", name)
			}
		}
	})
}
