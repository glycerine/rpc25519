package tube

// Regression test for finding H7 in hermes/REVIEW.md (red before the fix).
//
//	go test -count=1 -run '^TestReviewH7' .

import (
	"context"
	"net"
	"testing"
	"time"

	"github.com/glycerine/idem"
	rpc "github.com/glycerine/rpc25519"
)

type reviewAddr string

func (a reviewAddr) Network() string { return "tcp" }
func (a reviewAddr) String() string  { return string(a) }

type reviewConn struct {
	net.Conn
	remote reviewAddr
}

func (c reviewConn) RemoteAddr() net.Addr { return c.remote }

// H7. handlePing replaces the member's Det.Addr with the ephemeral source
// address of the pinger's TCP connection, and detailsChanged treats Addr as
// identity. A member that merely reconnects to the czar (same name, same
// PeerID, same listening URL) therefore bumps WithinCzarVersion although
// nobody joined or left. Hermes binds its data view to that version, so each
// such reconnect seals every replica and forces a fenced handoff that lasts
// until the sampled czar lease plus clock drift has run out.
func TestReviewH7_ReconnectOfSameIncarnationMustNotBumpMembershipVersion(t *testing.T) {
	s := NewCzar("review", "czar", &TubeNode{}, 0)
	s.cState.Store(int32(AmCzar))
	s.members.CzarName = "czar"
	s.members.CzarDet = &PeerDetailPlus{Det: &PeerDetail{Name: "czar", PeerID: "czar-incarnation"}}
	s.vers = &RMVersionTuple{CzarLeaseEpoch: 1, CzarLeaseUntilTm: time.Now().Add(time.Minute)}

	ping := func(source string) *PingReply {
		t.Helper()
		hdr := &rpc.HDR{Nc: reviewConn{remote: reviewAddr(source)}}
		rr := &pingReqReply{
			ctx: rpc.ContextWithHDR(context.Background(), hdr),
			args: &PeerDetailPlus{Det: &PeerDetail{
				Name: "member", PeerID: "member-incarnation", URL: "tcp://10.0.0.2:7000"}},
			reply: &PingReply{},
			done:  idem.NewIdemCloseChan(),
		}
		s.handlePing(rr)
		if rr.err != nil {
			t.Fatal(rr.err)
		}
		return rr.reply
	}

	joined := ping("10.0.0.2:40001").Vers
	if joined.WithinCzarVersion != 1 {
		t.Fatalf("setup: a join should bump the version once, got %v", joined.Short())
	}
	steady := ping("10.0.0.2:40001").Vers
	if !steady.VersionEqual(joined) {
		t.Fatalf("setup: a heartbeat on the same connection bumped the version to %v", steady.Short())
	}
	// Same incarnation, same listening URL, new TCP connection to the czar.
	after := ping("10.0.0.2:40002")
	if !after.Vers.VersionEqual(steady) {
		t.Fatalf("a reconnect by an unchanged member moved the membership version %v -> %v; "+
			"every Hermes replica will seal and wait out the czar lease before serving again",
			steady.Short(), after.Vers.Short())
	}
	if got, _ := after.Members.PeerNames.Get2("member"); got == nil || got.Det.Addr != "10.0.0.2:40002" {
		t.Fatalf("the czar must still learn the pinger's current source address, has %+v", got)
	}
}

// H7, second half. A member that loses a czar election adopts the winner's
// roster from the czar key with setVersNoUpcall and counts on its first ping
// reply to produce the upcall. Before the fix above that reply always carried
// a bumped version, because the member's ping arrived from a new source
// address. With the bump gone the reply can confirm exactly the roster
// already stored, so the upcall has to be remembered as owed: without it a
// surviving member never learns the new view and Hermes and ZeusDB stay
// sealed there for good.
func TestReviewH7_SilentRosterAdoptionStillUpcallsOnConfirmation(t *testing.T) {
	s := NewCzar("review", "member", &TubeNode{}, 0)
	s.UpcallMembershipChangeCh = make(chan *PingReply, 4)
	list := s.members.Clone()
	list.CzarName = "czar"
	list.CzarDet = &PeerDetailPlus{Det: &PeerDetail{Name: "czar", PeerID: "czar-incarnation"}}
	list.PeerNames.Set("member", &PeerDetailPlus{Det: &PeerDetail{Name: "member", PeerID: "member-incarnation"}})
	vers := &RMVersionTuple{CzarLeaseEpoch: 2, CzarLeaseUntilTm: time.Now().Add(time.Minute)}

	if err := s.setVersNoUpcall(vers, list, "lost the election; roster read from the czar key"); err != nil {
		t.Fatal(err)
	}
	if len(s.UpcallMembershipChangeCh) != 0 {
		t.Fatal("setup: the silent adoption must not upcall")
	}
	// First ping reply from the new czar: same epoch, same version, same members.
	if err := s.setVersUpcall(vers.Clone(), list.Clone(), "first ping reply"); err != nil {
		t.Fatal(err)
	}
	if len(s.UpcallMembershipChangeCh) != 1 {
		t.Fatalf("the user was never told about the roster of the new czar epoch (%d upcalls)", len(s.UpcallMembershipChangeCh))
	}
	// Later heartbeats with nothing new stay quiet.
	if err := s.setVersUpcall(vers.Clone(), list.Clone(), "heartbeat"); err != nil {
		t.Fatal(err)
	}
	if len(s.UpcallMembershipChangeCh) != 1 {
		t.Fatalf("an unchanged heartbeat produced another upcall (%d)", len(s.UpcallMembershipChangeCh))
	}
}

// T1 in hermes/REVIEW.md. closeAutoClientSockets restarts leader discovery by
// closing the connections a Tube client holds to the Raft nodes. It must
// leave alone the auto-client connections that other peer services on the
// same rpc25519 server opened, such as a Hermes replica's links to the other
// replicas.
func TestReviewT1_OnlyRaftNodeAutoClientsAreClosed(t *testing.T) {
	for _, tc := range []struct {
		name  string
		nodes map[string]string
		raft  []string
		other []string
	}{
		// The configuration holds full peer URLs; a connection reports
		// only scheme and host.
		{"tcp", map[string]string{"node_0": "tcp://10.0.0.1:7000/tube-replica/83thd9I-I9bm7w2vMxcHbPs8cxr4", "node_1": "tcp://10.0.0.2:7000/tube-replica/ZywWnR6_q-FQKsRB5er4"},
			[]string{"tcp://10.0.0.1:7000", "tcp://10.0.0.2:7000"},
			[]string{"tcp://10.0.0.9:41234", "tcp://10.0.0.1:7001", "tcp://10.0.0.1:70", "", "tcp://"}},
		{"tcp, bare addresses", map[string]string{"node_0": "tcp://10.0.0.1:7000", "node_1": "10.0.0.2:7000"},
			[]string{"tcp://10.0.0.1:7000", "tcp://10.0.0.2:7000"},
			[]string{"tcp://10.0.0.3:7000"}},
		{"simnet", map[string]string{"node_0": "simnet://srv_node_0/tube-replica/abc", "node_1": "simnet://srv_node_1"},
			[]string{"simnet://srv_node_0", "simnet://srv_node_1"},
			[]string{"simnet://srv_member-a", "simnet://srv_node_10", "simnet://srv_node_"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := &TubeNode{}
			s.cfg.Node2Addr = tc.nodes
			for _, addr := range tc.raft {
				if !s.autoClientIsToRaftNode(addr) {
					t.Errorf("connection to Raft node %q would be kept open", addr)
				}
			}
			for _, addr := range tc.other {
				if s.autoClientIsToRaftNode(addr) {
					t.Errorf("connection to %q, which is not a Raft node, would be closed", addr)
				}
			}
		})
	}
}
