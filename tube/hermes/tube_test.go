//go:build synctest

package hermes

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"testing/synctest"
	"time"

	"github.com/glycerine/rpc25519/tube"
)

func startMember(t *testing.T, clus *tube.TubeCluster, name string) (*Service, func()) {
	t.Helper()
	return startMemberWithConfig(t, *clus.Cfg, name)
}

func TestYogaDBServiceRestart(t *testing.T) {
	base := t.TempDir()
	t.Setenv("HERMES_DATA_DIR", "")
	synctest.Test(t, func(t *testing.T) {
		clus, _, _, _ := tube.SetupTestClusterWithCustomConfig(nil, t, 3, 0, 815)
		defer clus.Close()
		cfg := *clus.Cfg
		cfg.NoDisk = false
		cfg.DataDir = filepath.Join(base, "first-member")
		old, stop := startMemberWithConfig(t, cfg, "old")
		defer stop()
		waitInstalled(t, old, 1)
		path := old.replica.disk.db.Path
		raftPath, err := resolvedPath(old.member.TubeClient().GetKVStorePath())
		if err != nil || path == raftPath || filepath.Dir(path) != filepath.Dir(raftPath) {
			t.Fatalf("expected separate sibling databases, Hermes %q, Tube %q: %v", path, raftPath, err)
		}
		request := Request{Kind: FetchAdd, Key: "counter", ID: 1, Write: &Value{Vtyp: 42, Value: []byte{9}}}
		do := func(s *Service, q Request) Result {
			t.Helper()
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			got, err := s.Do(ctx, q)
			if err != nil {
				t.Fatal(err)
			}
			return got
		}
		do(old, request)
		read := Request{Kind: Read, ID: 2, Key: "counter"}
		before := do(old, read).Before
		stop() // every previous Hermes member is now gone
		// The node restarts as a new incarnation on the store it left. The
		// membership service vouches for the node, by name, so the store is
		// taken to be current. (Under another node's name it would not be:
		// nothing would vouch for that node, and the view would stay closed.)
		t.Setenv("HERMES_DATA_DIR", path)
		cfg.DataDir = filepath.Join(base, "second-member")
		time.Sleep(time.Second) // the simulated host frees its name
		fresh, stopFresh := startMemberWithConfig(t, cfg, "old")
		defer stopFresh()
		waitInstalled(t, fresh, 1)
		if got := do(fresh, request); got.Before != nil {
			t.Fatal("replayed an acknowledged increment")
		}
		after := do(fresh, read).Before
		if after == nil || !after.Equal(before) || after.Vtyp != 42 || string(after.Value) != "\x09" || after.Hlc == 0 {
			t.Fatalf("recovered counter %+v, originally %+v", after, before)
		}
	})
}

// A cannot receive a certificate during the partition. The followers must
// publish on peer votes while A still has the candidate marked Invalid.
func checkCircuitO3(t *testing.T, clus *tube.TubeCluster, a, b, c *Service) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	v := a.replica.target()
	for _, dest := range []*Service{b, c} {
		id := dest.replica.id
		if _, done, err := a.transport.Call(ctx, v.Routes[id], id, Request{Key: "warm", ID: 1}, nil); !done || err != nil {
			t.Fatalf("warm circuit to %s: done=%t err=%v", id, done, err)
		}
	}
	sim := clus.Cfg.RpcCfg.GetSimnet()
	a.member.TubeClient().DeafToReads(1)
	defer func() {
		if err := sim.AllHealthy(true, true); err != nil {
			t.Error(err)
		}
	}()
	q := Request{Key: "o3", ID: 1, Kind: Put, Write: Bytes("binary\xff")}
	if _, done, err := a.localTry(q, nil); done || err != nil {
		t.Fatalf("origin admission: done=%t err=%v", done, err)
	}
	read := Request{Key: "o3", ID: 2}
	// A read queued before the INV could already have observed absence.
	// Poll with fresh logical reads until the new value is visible.
	for i := range 80 {
		read.ID = uint64(2 + i)
		got, done, err := c.localTry(read, nil)
		if done && err == nil && resultMatches(q.Key, got, Result{Before: q.Write}) {
			a.replica.mu.Lock()
			originValid := a.replica.cell(q.Key).valid
			a.replica.mu.Unlock()
			if originValid {
				t.Fatal("origin validated despite Simnet blocking its input")
			}
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("follower never published while coordinator input was partitioned")
}

// A request that the remote end leaves unanswered for circuitTimeout must
// release the circuit. The next request to that incarnation reestablishes it.
func checkCircuitReconnect(t *testing.T, clus *tube.TubeCluster, src, dst *Service) {
	t.Helper()
	id := dst.replica.id
	addr := src.replica.target().Routes[id]
	peer := src.transport
	link, err := peer.link(t.Context(), id, addr)
	if err != nil {
		t.Fatal(err)
	}
	dst.member.TubeClient().DropSends(1)
	ctx, cancel := context.WithTimeout(context.Background(), 2*circuitTimeout)
	q := Request{ID: 100, Key: "k"}
	_, _, err = peer.Call(ctx, addr, id, q, nil)
	cancel()
	if healErr := clus.Cfg.RpcCfg.GetSimnet().AllHealthy(true, true); healErr != nil {
		t.Fatal(healErr)
	}
	if err == nil {
		t.Fatal("received a reply through a blocked sender")
	}
	peer.mu.Lock()
	stale := peer.links[id] == link
	peer.mu.Unlock()
	if stale {
		t.Fatal("timed-out circuit still eligible for reuse")
	}
	recovery, stop := context.WithTimeout(t.Context(), 5*time.Second)
	defer stop()
	for {
		got, done, err := peer.Call(recovery, addr, id, q, nil)
		if err == nil && done && resultMatches(q.Key, got, Result{Before: Bytes("two")}) {
			break
		}
		if recovery.Err() != nil {
			t.Fatalf("read after repair: done=%t got=%+v err=%v", done, got, err)
		}
		time.Sleep(10 * time.Millisecond)
	}
	if _, _, err := peer.Call(t.Context(), addr, "previous-incarnation", q, nil); err == nil {
		t.Fatal("peer accepted a request for another incarnation at its address")
	}
}

func TestTubeMembershipAndActivation(t *testing.T) { membershipAndActivation(t) }

// The same joins, partition, czar loss and Raft leader failover with RAM-only
// replicas. Every handoff takes its checkpoint from a surviving member's
// memory; nothing is read from or written to YogaDB.
func TestTubeMembershipAndActivationRAM(t *testing.T) {
	useRAMOnly(t)
	membershipAndActivation(t)
}

// A RAM-only replica must not create or open a database, even when the
// member is configured for disk and a data directory is named.
func TestRAMOnlyOpensNoStore(t *testing.T) {
	base := t.TempDir()
	dir := filepath.Join(base, "hermes")
	t.Setenv("HERMES_DATA_DIR", dir)
	useRAMOnly(t)
	synctest.Test(t, func(t *testing.T) {
		clus, _, _, _ := tube.SetupTestClusterWithCustomConfig(nil, t, 3, 0, 815)
		defer clus.Close()
		cfg := *clus.Cfg
		cfg.NoDisk = false
		cfg.DataDir = filepath.Join(base, "member")
		s, stop := startMemberWithConfig(t, cfg, "ram")
		defer stop()
		waitInstalled(t, s, 1)
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		defer cancel()
		if _, err := s.Do(ctx, Request{Key: "k", ID: 1, Kind: Put, Write: Bytes("in memory")}); err != nil {
			t.Fatal(err)
		}
		got, err := s.Do(ctx, Request{Key: "k"})
		if err != nil || got.Before == nil || string(got.Before.Value) != "in memory" {
			t.Fatalf("read %+v, %v", got.Before, err)
		}
		if s.replica.disk != nil {
			t.Fatal("a RAM-only replica opened a store")
		}
		if _, err := os.Stat(dir); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("a RAM-only replica touched its data directory %s: %v", dir, err)
		}
	})
}

// When every RAM-only member of the last activated view is gone, so is the
// data. A new member must not conclude that from silence and start the
// tablespace empty: it stays closed, as a disk replica would with no donor.
func TestRAMOnlyTotalLossStaysClosed(t *testing.T) {
	useRAMOnly(t)
	synctest.Test(t, func(t *testing.T) {
		clus, _, _, _ := tube.SetupTestClusterWithCustomConfig(nil, t, 3, 0, 815)
		defer clus.Close()
		a, stop := startMember(t, clus, "member-a")
		waitInstalled(t, a, 1)
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		if _, err := a.Do(ctx, Request{Key: "k", ID: 1, Kind: Put, Write: Bytes("only copy")}); err != nil {
			t.Fatal(err)
		}
		cancel()
		stop()

		b, stopB := startMember(t, clus, "member-b")
		defer stopB()
		deadline := time.Now().Add(30 * time.Second)
		for time.Now().Before(deadline) {
			b.replica.mu.Lock()
			installed := b.replica.data != nil
			b.replica.mu.Unlock()
			if installed {
				t.Fatal("a new member activated a view although every copy of the previous view is gone")
			}
			time.Sleep(200 * time.Millisecond)
		}
		if err := b.activationErr(); !errors.Is(err, errNoCurrentReplica) {
			t.Fatalf("a member that holds nothing, with nobody to give it the image, reports: %v", err)
		}
	})
}

func membershipAndActivation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clus, _, leader, _ := tube.SetupTestClusterWithCustomConfig(nil, t, 3, 0, 815)
		defer clus.Close()
		do := func(s *Service, q Request, want Result) Result {
			t.Helper()
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			got, err := s.Do(ctx, q)
			if err != nil || !resultMatches(q.Key, got, want) {
				t.Fatalf("request %+v got %+v, %v; want %+v", q, got, err, want)
			}
			return got
		}
		a, stopA := startMember(t, clus, "member-a")
		if _, err := Attach(t.Context(), a.member, ConfigHermes{Retry: a.period}); err == nil {
			t.Fatal("attached two replicas to one incarnation")
		}
		defer stopA()
		waitInstalled(t, a, 1)
		record := &Value{Key: "typed", Value: []byte{0, 0xff, 0}, Vtyp: 1<<63 + 7}
		put := record.clone()
		put.Hlc = tube.HLC(time.Now().Add(time.Hour).UnixNano())
		do(a, Request{Key: record.Key, ID: 1, Kind: Put, Write: put}, Result{})
		read := Request{Key: record.Key, ID: 2}
		stored := do(a, read, Result{Before: record}).Before
		if stored.Hlc <= put.Hlc {
			t.Fatal("write did not advance past the caller's HLC")
		}
		stale := stored.clone()
		stale.Hlc--
		miss := Request{Key: record.Key, ID: 12, Kind: CAShlc, Expect: stale, Write: nil}
		do(a, miss, Result{Before: stored})
		do(a, Request{Key: "k", ID: 1, Kind: CAS, Write: Bytes("one")}, Result{Swapped: true})
		b, stopB := startMember(t, clus, "member-b")
		defer stopB()
		waitInstalled(t, b, 2)
		waitInstalled(t, a, 2)
		do(b, Request{Key: "k", ID: 2}, Result{Before: Bytes("one")})
		c, stopC := startMember(t, clus, "member-c")
		defer stopC()
		waitInstalled(t, a, 3)
		waitInstalled(t, b, 3)
		waitInstalled(t, c, 3)
		do(c, read, Result{Before: stored})
		do(c, Request{Key: "k", ID: 3, Kind: CAS, Expect: Bytes("one"), Write: Bytes("two")}, Result{Before: Bytes("one"), Swapped: true})
		checkCircuitO3(t, clus, a, b, c)
		// Partition C's input. Two concurrent origins can invalidate one
		// another, but neither can complete without C's vote.
		c.member.TubeClient().DeafToReads(1)
		type response struct {
			result Result
			err    error
		}
		responses := make(chan response, 2)
		for i, svc := range []*Service{a, b} {
			go func() {
				ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
				defer cancel()
				result, err := svc.Do(ctx, Request{Key: "counter", ID: uint64(20 + i), Kind: FetchAdd, Write: Bytes("\x01")})
				responses <- response{result, err}
			}()
		}
		time.Sleep(500 * time.Millisecond)
		select {
		case result := <-responses:
			t.Fatalf("RMW completed during partition: %+v", result)
		default:
		}
		if err := clus.Cfg.RpcCfg.GetSimnet().AllHealthy(true, true); err != nil {
			t.Fatal(err)
		}
		var missing, one bool
		for range 2 {
			out := <-responses
			if out.err != nil {
				t.Fatal(out.err)
			}
			missing = missing || out.result.Before == nil
			one = one || resultMatches("counter", out.result, Result{Before: Bytes("\x01")})
		}
		if !missing || !one {
			t.Fatalf("increment receipts missing=%t one=%t", missing, one)
		}

		checkCircuitReconnect(t, clus, b, c)

		stopA()
		clus.Nodes[leader].Close()
		<-clus.Nodes[leader].Halt.Done.Chan
		waitInstalled(t, b, 2)
		waitInstalled(t, c, 2)
		read.ID++
		do(b, read, Result{Before: stored})
		update := Request{Key: record.Key, ID: 4, Kind: CAShlc, Expect: stored, Write: record}
		do(b, update, Result{Before: stored, Swapped: true})
		read.ID = 5
		after := do(c, read, Result{Before: record}).Before
		if after.Hlc <= stored.Hlc {
			t.Fatal("new origin assigned a version behind the recovered record")
		}
		// The current receipt survives handoff. Older requests have been retired.
		do(c, update, Result{Before: stored, Swapped: true})
		// The missed CAS reply has now been replaced. Repeat the original
		// transport attempt at a different peer after the view change.
		base := uint64(1)
		target := b.replica.target()
		// One attempt, no retry. This call used to fail about half the time
		// when the member heartbeat closed the link under it (T1 in
		// REVIEW.md); a retry here would hide that coming back.
		if _, _, err := b.transport.Call(t.Context(), target.Routes[c.replica.id], c.replica.id, miss, &base); !errors.Is(err, ErrOutcomeUnknown) {
			t.Fatalf("superseded forwarded CAS returned %v", err)
		}
		do(c, Request{Key: record.Key, ID: 13, Kind: CAShlc, Expect: stored, Write: nil}, Result{Before: after})
		typeOnly := &Value{Vtyp: 7}
		zero := &Value{}
		do(c, Request{Key: record.Key, ID: 6, Kind: CAS, Expect: stored, Write: typeOnly}, Result{Before: after, Swapped: true})
		do(b, Request{Key: record.Key, ID: 7, Kind: CAS, Expect: zero, Write: zero}, Result{Before: typeOnly})
		do(c, Request{Key: record.Key, ID: 8, Kind: CAS, Expect: typeOnly, Write: zero}, Result{Before: typeOnly, Swapped: true})
		do(b, Request{Key: record.Key, ID: 9, Kind: CAS, Expect: nil, Write: typeOnly}, Result{Before: zero})
		do(b, Request{Key: record.Key, ID: 10, Kind: CAS, Expect: zero, Write: nil}, Result{Before: zero, Swapped: true})
		do(c, Request{Key: record.Key, ID: 11, Kind: CAS, Expect: zero, Write: typeOnly}, Result{})
		do(b, Request{Key: "counter", ID: 22}, Result{Before: Bytes("\x02")})
		do(b, Request{Key: "k", ID: 4}, Result{Before: Bytes("two")})
		do(c, Request{Key: "k", ID: 3, Kind: CAS, Expect: Bytes("one"), Write: Bytes("two")}, Result{Before: Bytes("one"), Swapped: true})
	})
}
