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
	"sync"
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
	cfg.MyName = name
	cfg.PeerServiceName = tube.TUBE_CLIENT
	cfg.ClockDriftBound = 500 * time.Millisecond
	m := tube.NewRMember(t.Name(), &cfg)
	m.TestingAmCzarCh = nil
	m.Start()
	ctx, cancel := context.WithCancel(t.Context())
	s, err := Attach(ctx, m, 100*time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- s.Run(ctx) }()
	return s, sync.OnceFunc(func() {
		cancel()
		m.Czar.Halt.RequestStop()
		err := <-done
		if !errors.Is(err, ErrUnavailable) && !errors.Is(err, context.Canceled) {
			t.Errorf("service stopped: %v", err)
		}
		<-m.Czar.Halt.Done.Chan
	})
}
func waitRoster(t *testing.T, s *Service, n int) {
	t.Helper()
	var diag string
	for range 1000 {
		ready := false
		err := s.onLoop(t.Context(), func() {
			ready = s.leased() && len(s.m.ids) == n
			diag = fmt.Sprintf("observed=%+v active=%t grant=%+v activation=%v", s.observed, s.m != nil, s.grant, s.activationErr)
		})
		if err != nil {
			t.Fatal(err)
		}
		if ready {
			return
		}
		time.Sleep(100 * time.Millisecond)
	}
	t.Fatalf("%s did not acquire a %d-member lease: %s", s.id, n, diag)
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
func TestNoHealPartition(t *testing.T) {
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
		applied := false
		for i := 0; i < 100 && !applied; i++ {
			time.Sleep(20 * time.Millisecond)
			_ = b.onLoop(t.Context(), func() { applied = b.m != nil && equal(b.m.keys["x"], word("pending")) && !b.m.readable([]string{"x"}) })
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
		if !equal(before.Before[0], word("pending")) || !equal(before.Before[1], word("pending")) {
			t.Fatal("lost surviving applied R-INV", before)
		}
		mustTx(t, b, Transaction{txPut("x", "new"), txPut("y", "new")})
		after := mustTx(t, c, Transaction{txGet("x"), txGet("y")})
		if !equal(after.Before[0], word("new")) || !equal(after.Before[1], word("new")) {
			t.Fatal("stale reconfigured read", after)
		}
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
		mustTx(t, a, Transaction{txPut("a", "persist"), txPut("b", "persist")})
		stop()
		cfg.DataDir = filepath.Join(base, "tube-b")
		b, stop := startMember(t, cfg, "b")
		defer stop()
		waitRoster(t, b, 1)
		out := mustTx(t, b, Transaction{txGet("a"), txGet("b")})
		if !equal(out.Before[0], word("persist")) || !equal(out.Before[1], word("persist")) {
			t.Fatal(out)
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
	for _, op := range input.(Transaction) {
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
				sum.SetBytes(old.Bytes)
			}
			sum.Add(sum, new(big.Int).SetBytes(op.Value.Bytes))
			s[op.Key] = &Value{sum.Bytes(), op.Value.Vtyp}
		case Check:
			if !equal(old, op.Value) {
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
	if got.err == nil && got.res.Applied == ok && slices.EqualFunc(before, got.res.Before, equal) {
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
					tx = Transaction{{Add, x, &Value{[]byte{1}, 7}}, txGet(y)}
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
		model := porc.NondeterministicModel{Init: func() []any { return []any{map[string]*Value{}} }, Step: referenceStep, Equal: func(a, b any) bool { return maps.EqualFunc(a.(map[string]*Value), b.(map[string]*Value), equal) }}
		if !porc.CheckOperations(model.ToModel(), history) {
			t.Fatalf("nonlinearizable transaction history %+v", history)
		}
	})
}
