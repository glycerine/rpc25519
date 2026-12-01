package tube

import (
	"context"
	"errors"
	"slices"
	"sync"
	"testing"
	"time"
)

// Exercise a real remote session and inspection circuit. Pause one startup
// and fail another once to distinguish local enrollment from local status.
func TestLaunchOnVotersAndShadow(t *testing.T) {
	onlyBubbled(t, func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
		defer cancel()
		cfg := NewTubeConfigTest(3, t.Name(), faketime)
		gate := make(chan struct{})
		attempts := make(map[string]int)
		var mu sync.Mutex
		cfg.SetDatabaseRunner(func(ctx context.Context, name string, host TubeConfig, report func(bool)) error {
			key := host.MyName + "/" + name
			mu.Lock()
			attempts[key]++
			attempt := attempts[key]
			mu.Unlock()
			if key == "late-shadow/zeus" {
				if attempt == 1 {
					return errors.New("temporary start failure")
				}
				select {
				case <-gate:
				case <-ctx.Done():
					return ctx.Err()
				}
			}
			report(true)
			<-ctx.Done()
			report(false)
			return ctx.Err()
		})
		c, _, lead, _ := SetupTestClusterWithCustomConfig(cfg, t, 3, 0, 55)
		leader := c.Nodes[lead]
		defer c.Close()
		cc := *cfg
		cc.PeerServiceName = TUBE_CLIENT
		cc.RpcCfg = cfg.RpcCfg.CloneForNewServer()
		cc.RpcCfg.ServerAddr = "launch-client"
		cli := NewTubeNode("launch-client", &cc)
		if err := cli.InitAndStart(); err != nil {
			t.Fatal(err)
		}
		defer cli.Close()
		sess, _, err := cli.CreateNewSession(ctx, leader.name, leader.URL)
		if err != nil {
			t.Fatal(err)
		}
		defer sess.Close()
		waitFor := func(n *TubeNode, names ...string) {
			t.Helper()
			for {
				_, insp, _, _, _, _, _, err := cli.GetPeerListFrom(ctx, n.URL, n.name)
				if err != nil {
					t.Fatal(err)
				}
				if slices.Equal(insp.LaunchedServerNames(), names) {
					return
				}
				select {
				case <-ctx.Done():
					t.Fatalf("%s reports %v, want %v", n.name, insp.LaunchedServerNames(), names)
				case <-time.After(25 * time.Millisecond):
				}
			}
		}
		if err := sess.Launch(ctx, "other"); err == nil {
			t.Fatal("accepted unknown service")
		}
		waitFor(leader)
		if err := sess.Launch(ctx, "zeus"); err != nil {
			t.Fatal(err)
		}
		waitFor(leader, "zeus")
		waitFor(c.Nodes[1], "zeus")
		shadowCfg := *cfg
		shadowCfg.PeerServiceName = TUBE_REPLICA
		shadowCfg.RpcCfg = cfg.RpcCfg.CloneForNewServer()
		shadowCfg.RpcCfg.ServerAddr = "late-shadow"
		shadow := NewTubeNode("late-shadow", &shadowCfg)
		if err := shadow.InitAndStart(); err != nil {
			t.Fatal(err)
		}
		defer shadow.Close()
		// The new shadow already has a live circuit to the cluster when admitted.
		if _, _, _, _, _, _, _, err := leader.GetPeerListFrom(ctx, shadow.URL, shadow.name); err != nil {
			t.Fatal(err)
		}
		_, _, err = cli.AddPeerIDToCluster(ctx, false, true, shadow.name, shadow.PeerID, TUBE_REPLICA, shadow.BaseServerHostPort(), leader.URL, 5*time.Second)
		if err != nil {
			t.Fatal(err)
		}

		for !hasLaunchMember(shadow.Inspect().ShadowReplicas, shadow.name) {
			select {
			case <-ctx.Done():
				t.Fatal("shadow did not receive admission")
			case <-time.After(50 * time.Millisecond):
			}
		}
		for _, name := range []string{"hermes", "hermes"} {
			if err := sess.Launch(ctx, name); err != nil {
				t.Fatal(err)
			}
		}
		waitFor(leader, "zeus", "hermes")
		waitFor(c.Nodes[1], "zeus", "hermes")
		waitFor(shadow, "hermes")
		mu.Lock()
		previous := attempts["late-shadow/zeus"]
		mu.Unlock()
		if previous != 0 {
			t.Fatal("new shadow inherited the earlier Zeus launch")
		}
		for range 2 {
			if err := sess.Launch(ctx, "zeus"); err != nil {
				t.Fatal(err)
			}
		}
		close(gate)
		waitFor(shadow, "zeus", "hermes")
		if len(cli.Inspect().LaunchedServerNames()) != 0 {
			t.Fatal("client started database servers")
		}
		mu.Lock()
		defer mu.Unlock()
		for _, n := range append(slices.Clone(c.Nodes), shadow) {
			for _, name := range launchNames {
				want := 1
				if n == shadow && name == "zeus" {
					want = 2
				}
				if got := attempts[n.name+"/"+name]; got != want {
					t.Fatalf("%s %s: %d starts, want %d", n.name, name, got, want)
				}
			}
		}
	})
}

func TestDatabaseLaunchMarkersAreLocal(t *testing.T) {
	// Raft restores and transferred snapshots cannot enroll the receiving
	// node. Reopening the same local data directory does restore selections.
	selected, fresh := t.TempDir(), t.TempDir()
	node := func(dir string) *TubeNode {
		n := &TubeNode{}
		n.cfg.DataDir = dir
		if err := n.initDatabaseLaunches(t.Context()); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(n.databases.stop)
		return n
	}
	n := node(selected)
	n.state = &RaftState{MC: &MemberConfig{PeerNames: NewOmap[string, *PeerDetail]()}}
	n.name = "voter"
	n.state.MC.PeerNames.Set(n.name, &PeerDetail{})
	n.cfg.runDatabase = func(ctx context.Context, _ string, _ TubeConfig, _ func(bool)) error { <-ctx.Done(); return ctx.Err() }
	for _, name := range []string{"hermes", "zeus", "hermes"} {
		if err := n.acceptLaunch(name); err != nil {
			t.Fatal(err)
		}
	}
	if got := node(selected).databases.desired; got != 3 {
		t.Fatalf("restarted node: %d", got)
	}
	other := node(fresh)
	other.state = n.state.clone()
	if other.databases.desired != 0 {
		t.Fatal("new node inherited another node's selection")
	}
}
