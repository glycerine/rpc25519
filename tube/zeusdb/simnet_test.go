//go:build synctest

package zeusdb

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"math/big"
	"math/rand"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	porc "github.com/glycerine/porcupine"
	rpc "github.com/glycerine/rpc25519"
	"github.com/glycerine/rpc25519/tube"
)

func startMember(t *testing.T, cfg tube.TubeConfig, name string) (*Service, func()) {
	t.Helper()
	return startMemberWithConfig(t, cfg, name, 100*time.Millisecond)
}
func mustTx(t *testing.T, s *Service, tx Transaction) Result {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	res, err := s.Transact(ctx, tx)
	if err != nil {
		t.Fatal(err)
	}
	return res
}
func TestNoHealPartition(t *testing.T) { noHealPartition(t) }

// The same partition with RAM-only replicas. The R-INV that only one
// survivor installed exists in that survivor's memory and nowhere else; the
// recovered view must still contain it.
func TestNoHealPartitionRAM(t *testing.T) {
	useRAMOnly(t)
	noHealPartition(t)
}

func noHealPartition(t *testing.T) {
	defer runtime.GOMAXPROCS(runtime.GOMAXPROCS(1))
	synctest.Test(t, func(t *testing.T) {
		rpc.PrepareForSimnet(73, true)
		cfg := tube.NewTubeConfigTest(3, t.Name(), true)
		cfg.InitialSimnetScenario = 73
		cfg.RpcCfg.InitialSimnetScenario = 73
		clus, _, _, _ := tube.SetupTestClusterWithCustomConfig(cfg, t, 3, 0, 818)
		sim := cfg.RpcCfg.GetSimnet()
		defer func() { clus.Close(); <-sim.Halt.Done.Chan }()
		peers := make([]*Service, 3)
		for i := range peers {
			var stop func()
			peers[i], stop = startMember(t, *cfg, fmt.Sprintf("member-%d", i))
			defer stop()
		}
		for _, p := range peers {
			waitRoster(t, p, 3)
		}
		a, b, c := peers[0], peers[1], peers[2]
		mustTx(t, a, Transaction{txPut("x", "old"), txPut("y", "old")})
		// C cannot receive the next R-INV. A can still deliver it to B.
		c.member.TubeClient().DeafToReads(1)
		defer func() {
			if err := sim.AllHealthy(true, false); err != nil {
				t.Error(err)
			}
		}()
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		go func() { _, _ = a.Transact(ctx, Transaction{txPut("x", "pending"), txPut("y", "pending")}) }()
		var pendingVersion tube.HLC
		applied := false
		for i := 0; i < 100 && !applied; i++ {
			time.Sleep(20 * time.Millisecond)
			_ = b.onLoop(t.Context(), func() {
				applied = b.m != nil && matchesPayload(b.m.keys["x"], word("pending")) && !b.m.readable([]string{"x"})
				if applied {
					pendingVersion = b.m.keys["x"].Hlc
				}
			})
		}
		if !applied {
			t.Fatal("did not reach the partial R-INV crash window")
		}
		oldHost := a.member.TubeClient().MyPeer.BaseServerName
		if _, err := sim.AlterHost(oldHost, rpc.ISOLATE); err != nil {
			t.Fatal(err)
		}
		clus.IsolateNode(0) // leave two of the three Tube voters together
		if err := sim.RepairHost(c.member.TubeClient().MyPeer.BaseServerName, false, false, false, false); err != nil {
			t.Fatal(err)
		}
		waitRoster(t, b, 2)
		waitRoster(t, c, 2)
		before := mustTx(t, c, Transaction{txGet("x"), txGet("y")})
		if pendingVersion == 0 {
			t.Fatal("pending write had no HLC")
		}
		requireRecord(t, before.Before[0], "x", []byte("pending"), 7, pendingVersion)
		requireRecord(t, before.Before[1], "y", []byte("pending"), 7, pendingVersion)
		mustTx(t, b, Transaction{txPut("x", "new"), txPut("y", "new")})
		after := mustTx(t, c, Transaction{txGet("x"), txGet("y")})
		if after.Before[0] == nil || after.Before[0].Hlc <= pendingVersion {
			t.Fatal("successor HLC did not advance", after)
		}
		requireRecord(t, after.Before[0], "x", []byte("new"), 7, after.Before[0].Hlc)
		requireRecord(t, after.Before[1], "y", []byte("new"), 7, after.Before[0].Hlc)
		if _, err := a.Transact(t.Context(), Transaction{txGet("x")}); !errors.Is(err, ErrUnavailable) {
			t.Fatal("isolated replica served an expired lease", err)
		}
	})
}
func TestServiceDiskRestart(t *testing.T) {
	base := t.TempDir()
	t.Setenv("ZEUSDB_DATA_DIR", filepath.Join(base, "zeus"))
	synctest.Test(t, func(t *testing.T) {
		clus, _, _, _ := tube.SetupTestClusterWithCustomConfig(nil, t, 3, 0, 819)
		defer clus.Close()
		cfg := *clus.Cfg
		cfg.NoDisk = false
		cfg.DataDir = filepath.Join(base, "tube-a")
		a, stop := startMember(t, cfg, "a")
		waitRoster(t, a, 1)
		first := mustTx(t, a, Transaction{txPut("a", "persist"), txPut("b", "persist"), txGet("a")}).Before[2]
		// Delete the only record carrying a far-future timestamp before restart.
		future := tube.PhysicalTime48() + 1<<48
		last := mustTx(t, a, Transaction{{Put, "gone", &Value{Hlc: future}}, {Kind: Delete, Key: "gone"}}).Before[1]
		stop()

		// The node restarts as a new incarnation and resumes from its store.
		time.Sleep(time.Second) // the simulated host frees its name
		cfg.DataDir = filepath.Join(base, "tube-b")
		b, stop := startMember(t, cfg, "a")
		defer stop()
		waitRoster(t, b, 1)
		out := mustTx(t, b, Transaction{txGet("a"), txGet("b")})
		requireRecord(t, out.Before[0], "a", []byte("persist"), 7, first.Hlc)
		requireRecord(t, out.Before[1], "b", []byte("persist"), 7, first.Hlc)
		next := mustTx(t, b, Transaction{txPut("gone", "new"), txGet("gone")})
		if next.Before[0] != nil || last.Hlc <= future || next.Before[1].Hlc <= last.Hlc {
			t.Fatal("lost accepted clock across restart", next, last)
		}
	})
}

type observedResult struct {
	res Result
	err error
}

func referenceStep(state, input, output any) []any {
	start := state.(map[string]*Value)
	s := maps.Clone(start)
	got := output.(observedResult)
	if errors.Is(got.err, ErrUnavailable) {
		return []any{start}
	}
	before := []*Value{}
	ok := true
	for i, op := range input.(Transaction) {
		if got.err == nil && i < len(got.res.Before) {
			v := got.res.Before[i]
			if v != nil && (v.Key != op.Key || v.Hlc <= 0) {
				return nil
			}
		}
		old := s[op.Key]
		before = append(before, old)
		switch op.Kind {
		case Put:
			s[op.Key] = op.Value
		case Delete:
			delete(s, op.Key)
		case Add:
			sum := new(big.Int)
			if old != nil {
				sum.SetBytes(old.Val)
			}
			sum.Add(sum, new(big.Int).SetBytes(op.Value.Val))
			s[op.Key] = &Value{Val: sum.Bytes(), Vtyp: op.Value.Vtyp}
		case Check:
			if !matchesPayload(old, op.Value) {
				ok = false
				s = start
			}
		}
		if !ok {
			break
		}
	}
	if errors.Is(got.err, ErrOutcomeUnknown) {
		return []any{start, s}
	}
	if got.err == nil && got.res.Applied == ok && slices.EqualFunc(before, got.res.Before, matchesPayload) {
		return []any{s}
	}
	return nil
}
func setting(t *testing.T, k string, def, minVal int) int {
	t.Helper()
	s := os.Getenv(k)
	if s == "" {
		return def
	}
	n, err := strconv.Atoi(s)
	if err != nil || n < minVal {
		t.Fatalf("invalid %s=%q", k, s)
	}
	return n
}
func TestSimnetSchedules(t *testing.T) {
	first := setting(t, "SCEN0", 1, 0)
	count := setting(t, "SCEN_BATCH", 3, 1)
	steps := setting(t, "ZEUSDB_SIMNET_STEPS", 24, 3)
	for i := range count {
		seed := int64(first + i)
		t.Run(strconv.FormatInt(seed, 10), func(t *testing.T) { runSchedule(t, seed, steps) })
	}
}

// TestSimnetSchedulesRAM runs the fault schedules, including the member
// replacement, with RAM-only replicas. SCEN_BATCH_RAM sets how many seeds.
func TestSimnetSchedulesRAM(t *testing.T) {
	useRAMOnly(t)
	first := setting(t, "SCEN0", 1, 0)
	count := setting(t, "SCEN_BATCH_RAM", 3, 1)
	steps := setting(t, "ZEUSDB_SIMNET_STEPS", 24, 3)
	for i := range count {
		seed := int64(first + i)
		t.Run(strconv.FormatInt(seed, 10), func(t *testing.T) { runSchedule(t, seed, steps) })
	}
}

// A RAM-only replica must not create or open a database, even when the
// member is configured for disk and a data directory is named.
func TestRAMOnlyOpensNoStore(t *testing.T) {
	base := t.TempDir()
	dir := filepath.Join(base, "zeus")
	t.Setenv("ZEUSDB_DATA_DIR", dir)
	useRAMOnly(t)
	synctest.Test(t, func(t *testing.T) {
		clus, _, _, _ := tube.SetupTestClusterWithCustomConfig(nil, t, 3, 0, 819)
		defer clus.Close()
		cfg := *clus.Cfg
		cfg.NoDisk = false
		cfg.DataDir = filepath.Join(base, "tube-a")
		a, stop := startMember(t, cfg, "a")
		defer stop()
		waitRoster(t, a, 1)
		mustTx(t, a, Transaction{txPut("k", "in memory"), txPut("other", "too")})
		got := mustTx(t, a, Transaction{txGet("k")})
		if !matchesPayload(got.Before[0], word("in memory")) {
			t.Fatal(got)
		}
		if a.disk != nil || a.ram == nil {
			t.Fatal("a RAM-only replica opened a store")
		}
		if _, err := os.Stat(dir); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("a RAM-only replica touched its data directory %s: %v", dir, err)
		}
	})
}

// When every RAM-only member of the last activated view is gone, so is the
// data. A new member must not conclude that from silence and start the
// tablespace empty: it stays closed, as a disk replica would with no witness.
func TestRAMOnlyTotalLossStaysClosed(t *testing.T) {
	useRAMOnly(t)
	synctest.Test(t, func(t *testing.T) {
		clus, _, _, _ := tube.SetupTestClusterWithCustomConfig(nil, t, 3, 0, 819)
		defer clus.Close()
		a, stop := startMember(t, *clus.Cfg, "a")
		waitRoster(t, a, 1)
		mustTx(t, a, Transaction{txPut("k", "only copy")})
		stop()

		b, stopB := startMember(t, *clus.Cfg, "b")
		defer stopB()
		deadline := time.Now().Add(30 * time.Second)
		var reason error
		for time.Now().Before(deadline) {
			active := false
			if err := b.onLoop(t.Context(), func() { active, reason = b.m != nil, b.activationErr }); err != nil {
				t.Fatal(err)
			}
			if active {
				t.Fatal("a new member activated a view although every copy of the previous view is gone")
			}
			time.Sleep(200 * time.Millisecond)
		}
		if reason == nil {
			t.Fatal("the member is closed without saying why")
		}
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		if _, err := b.Transact(ctx, Transaction{txGet("k")}); !errors.Is(err, ErrUnavailable) {
			t.Fatalf("read on the closed tablespace: %v", err)
		}
	})
}
func logPeers(t *testing.T, peers []*Service) {
	t.Helper()
	for _, p := range peers {
		_ = p.onLoop(t.Context(), func() {
			if p.m == nil {
				t.Logf("%s inactive grant=%+v observed=%+v activation=%v", p.id, p.grant, p.observed, p.activationErr)
				return
			}
			m := p.m
			t.Logf("%s leased=%t members=%v roster=%d/%d mark=%d directive=%d grant=%+v requests=%+v head=%+v slots=%d seen=%v val=%v peerReports=%+v", m.id, p.leased(), m.ids, m.roster.View.CzarLeaseEpoch, m.roster.View.WithinCzarVersion, m.mark, m.directive, m.grant, m.requests, m.request(), len(m.slots), m.seen, m.val, m.peers)
		})
	}
}
func runSchedule(t *testing.T, seed int64, steps int) {
	defer runtime.GOMAXPROCS(runtime.GOMAXPROCS(1))
	synctest.Test(t, func(t *testing.T) {
		const n = 3
		rpcSeed := seed
		if rpcSeed == 0 {
			rpcSeed = -1
		}
		rpc.PrepareForSimnet(rpcSeed, true)
		cfg := tube.NewTubeConfigTest(n, t.Name(), true)
		cfg.InitialSimnetScenario = seed
		cfg.RpcCfg.InitialSimnetScenario = seed
		clus, _, _, _ := tube.SetupTestClusterWithCustomConfig(cfg, t, n, 0, 817)
		sim := cfg.RpcCfg.GetSimnet()
		defer func() { clus.Close(); <-sim.Halt.Done.Chan }()
		peers := make([]*Service, n)
		stops := make([]func(), n)
		for i := range peers {
			peers[i], stops[i] = startMember(t, *cfg, fmt.Sprintf("member-%d", i))
			defer stops[i]()
		}
		for _, p := range peers {
			waitRoster(t, p, n)
		}
		if sim.GetSimnetSnapshot(true).ScenarioNum != seed {
			t.Fatal("wrong simnet seed")
		}
		rng := rand.New(rand.NewSource(seed))
		var clock atomic.Int64
		var history []porc.Operation
		var log strings.Builder
		defer func() {
			if t.Failed() {
				t.Logf("seed=%d\n%s", seed, log.String())
			}
		}()
		run := func(p *Service, tx Transaction, i int) porc.Operation {
			op := porc.Operation{Input: tx, ClientId: i, Call: clock.Add(1)}
			ctx, cancel := context.WithTimeout(t.Context(), 25*time.Second)
			res, err := p.Transact(ctx, tx)
			cancel()
			op.Output = observedResult{res, err}
			op.Return = clock.Add(1)
			return op
		}
		for offset := 0; offset < steps; offset += n {
			victim, fault := rng.Intn(n), rng.Intn(5)
			hold := time.Duration(50+rng.Intn(200)) * time.Millisecond
			if offset == 0 {
				fault = 0
			}
			fmt.Fprintf(&log, "offset=%d victim=%d fault=%d duration=%s\n", offset, victim, fault, hold)
			switch fault {
			case 0:
				peers[victim].member.TubeClient().DropSends(1)
			case 1:
				peers[victim].member.TubeClient().DeafToReads(1)
			case 2:
				clus.IsolateNode(victim)
			case 3:
				clus.Nodes[victim].DropSends(0.75)
			}
			out := make(chan porc.Operation, n)
			count := min(n, steps-offset)
			for i := range count {
				x, y := strconv.Itoa(rng.Intn(4)), strconv.Itoa(rng.Intn(4))
				v := word(strconv.Itoa(offset + i))
				var tx Transaction
				switch rng.Intn(5) {
				case 0:
					tx = Transaction{txGet(x), txGet(y)}
				case 1:
					tx = Transaction{{Put, x, v}, {Put, y, v}}
				case 2:
					tx = Transaction{{Add, x, &Value{Val: []byte{1}, Vtyp: 7}}, txGet(y)}
				case 3:
					tx = Transaction{{Check, x, nil}, {Put, y, v}}
				default:
					tx = Transaction{txGet(x), {Kind: Delete, Key: y}}
				}
				dest := rng.Intn(n)
				peer := peers[dest]
				program, _ := json.Marshal(tx)
				fmt.Fprintf(&log, "client=%d dest=%d program=%s\n", i, dest, program)
				go func() { out <- run(peer, tx, i) }()
			}
			time.Sleep(hold)
			if err := sim.AllHealthy(true, rng.Intn(2) == 0); err != nil {
				t.Fatal(err)
			}
			if offset == n*((steps/n)/2) {
				stops[victim]()
				peers[victim], stops[victim] = startMember(t, *cfg, "replacement")
				defer stops[victim]()
			}
			for range count {
				op := <-out
				history = append(history, op)
				response, _ := json.Marshal(op.Output.(observedResult).res)
				fmt.Fprintf(&log, "client=%d call=%d return=%d response=%s err=%v\n", op.ClientId, op.Call, op.Return, response, op.Output.(observedResult).err)
				if errors.Is(op.Output.(observedResult).err, context.DeadlineExceeded) {
					logPeers(t, peers)
					t.Fatal("timed out after network repair", op)
				}
			}
			for _, p := range peers {
				waitRoster(t, p, n)
			}
		}
		// A delayed Tube upcall can change the view between the roster
		// poll and a final snapshot. Sample every surviving member within
		// a single deadline, including time spent waiting for its new lease.
		for i, p := range peers {
			tx := Transaction{txGet("0"), txGet("1"), txGet("2"), txGet("3")}
			op := porc.Operation{ClientId: i, Input: tx, Call: clock.Add(1)}
			ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
			for {
				res, err := p.Transact(ctx, tx)
				if err == nil {
					op.Output = observedResult{res: res}
					op.Return = clock.Add(1)
					history = append(history, op)
					break
				}
				if ctx.Err() != nil || (!errors.Is(err, ErrUnavailable) && !errors.Is(err, ErrOutcomeUnknown)) {
					cancel()
					logPeers(t, peers)
					t.Fatal("final snapshot unavailable", err)
				}
				time.Sleep(100 * time.Millisecond)
			}
			cancel()
		}
		for i := range history {
			if errors.Is(history[i].Output.(observedResult).err, ErrOutcomeUnknown) {
				history[i].Return = clock.Add(1)
			}
		}
		model := porc.NondeterministicModel{Init: func() []any { return []any{map[string]*Value{}} }, Step: referenceStep, Equal: func(a, b any) bool {
			return maps.EqualFunc(a.(map[string]*Value), b.(map[string]*Value), matchesPayload)
		}}
		if !porc.CheckOperations(model.ToModel(), history) {
			t.Fatalf("nonlinearizable transaction history %+v", history)
		}
	})
}
