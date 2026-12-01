//go:build synctest

package hermes

import (
	"context"
	"errors"
	"fmt"
	"math/rand"
	"os"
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

func positiveEnv(t *testing.T, key string, fallback int, min int) int {
	t.Helper()
	if raw, ok := os.LookupEnv(key); ok {
		n, err := strconv.Atoi(raw)
		if err != nil || n < min {
			t.Fatalf("invalid %s=%q", key, raw)
		}
		return n
	}
	return fallback
}

func TestSimnetFaultSchedules(t *testing.T) {
	first := positiveEnv(t, "SCEN0", 1, 0)
	count := positiveEnv(t, "SCEN_BATCH", 1, 1)
	steps := positiveEnv(t, "HERMES_SIMNET_STEPS", 25, 5)
	for i := range count {
		seed := int64(first + i)
		t.Run(strconv.FormatInt(seed, 10), func(t *testing.T) {
			runSimnetSeed(t, seed, steps)
		})
	}
}

// TestSimnetFaultSchedulesRAM runs the fault schedules, including the member
// replacement, with RAM-only replicas. SCEN_BATCH_RAM sets how many seeds.
func TestSimnetFaultSchedulesRAM(t *testing.T) {
	useRAMOnly(t)
	first := positiveEnv(t, "SCEN0", 1, 0)
	count := positiveEnv(t, "SCEN_BATCH_RAM", 2, 1)
	steps := positiveEnv(t, "HERMES_SIMNET_STEPS", 25, 5)
	for i := range count {
		seed := int64(first + i)
		t.Run(strconv.FormatInt(seed, 10), func(t *testing.T) {
			runSimnetSeed(t, seed, steps)
		})
	}
}

func FuzzSimnetFaultSchedule(f *testing.F) {
	for _, seed := range []int64{3, -102, 89} {
		f.Add(seed)
	}
	f.Fuzz(func(t *testing.T, seed int64) { runSimnetSeed(t, seed, 25) })
}

type simnetResponse struct {
	op       porc.Operation
	err      error
	attempts int
}

// Keep the external invocation open across timeouts and intentionally lost
// update responses. Retry an immutable command at a different replica.
func simnetClient(ctx context.Context, peers []*Service, dest, client int, q Request, lose bool, clock *atomic.Int64) simnetResponse {
	out := simnetResponse{op: porc.Operation{ClientId: client, Input: q, Call: clock.Add(1)}}
	var base *uint64
	var lost Result
	checkReceipt := false
	for ctx.Err() == nil {
		if q.Kind != Read && base == nil {
			rev, ok := peers[dest].replica.revision(q.Key)
			if !ok {
				dest = (dest + 1) % len(peers)
				time.Sleep(10 * time.Millisecond)
				continue
			}
			base = &rev
		}
		attempt, cancel := context.WithTimeout(ctx, 900*time.Millisecond)
		got, err := peers[dest].do(attempt, q, base)
		cancel()
		out.attempts++
		dest = (dest + 1) % len(peers)
		if errors.Is(err, errConflict) {
			if checkReceipt {
				out.err = errors.New("certified update reported a lost race")
				return out
			}
			base = nil
			continue
		}
		if errors.Is(err, ErrOutcomeUnknown) {
			out.op.Output, out.op.Return = unknownResult{}, clock.Add(1)
			if checkReceipt {
				out.op.Output = lost
			}
			return out
		}
		if err != nil {
			continue
		}
		if lose {
			lose, checkReceipt, lost = false, true, got
			continue
		}
		out.op.Output, out.op.Return = got, clock.Add(1)
		if checkReceipt && (got.Swapped != lost.Swapped || !got.Before.Equal(lost.Before)) {
			out.err = fmt.Errorf("retry returned %+v after lost reply %+v", got, lost)
		}
		return out
	}
	out.err = ctx.Err()
	return out
}

func runSimnetSeed(t *testing.T, seed int64, steps int) {
	t.Helper()
	defer runtime.GOMAXPROCS(runtime.GOMAXPROCS(1))
	synctest.Test(t, func(t *testing.T) {
		const n = 5
		rpcSeed := seed
		if rpcSeed == 0 { // PrepareForSimnet reserves zero.
			rpcSeed = -1
		}
		rpc.PrepareForSimnet(rpcSeed, true)
		cfg := tube.NewTubeConfigTest(n, t.Name(), true)
		cfg.InitialSimnetScenario, cfg.RpcCfg.InitialSimnetScenario = seed, seed
		clus, _, _, _ := tube.SetupTestClusterWithCustomConfig(cfg, t, n, 0, 816)
		sim := cfg.RpcCfg.GetSimnet()
		defer func() { clus.Close(); <-sim.Halt.Done.Chan }()
		peers := make([]*Service, n)
		stops := make([]func(), n)
		for i := range peers {
			peers[i], stops[i] = startMember(t, clus, fmt.Sprintf("member-%d", i))
			defer stops[i]()
		}
		for _, s := range peers {
			waitInstalled(t, s, n)
		}
		snap := sim.GetSimnetSnapshot(true)
		if snap.ScenarioNum != seed {
			t.Fatalf("simnet scenario %d, requested %d", snap.ScenarioNum, seed)
		}

		commands := rand.New(rand.NewSource(seed))
		faults := rand.New(rand.NewSource(^seed))
		var clock atomic.Int64
		var history []porc.Operation
		var schedule strings.Builder
		var injections, retries int
		defer func() {
			if t.Failed() {
				t.Logf("seed=%d operations=%+v\nschedule:\n%s", seed, history, schedule.String())
			}
		}()
		for offset := 0; offset < steps; offset += n {
			count := min(n, steps-offset)
			host := faults.Intn(n)
			victim := peers[host].member.TubeClient()
			fault := faults.Intn(6)
			second := (host + 1 + faults.Intn(n-1)) % n
			if offset == 0 { // Every corpus entry exercises a real fault.
				fault = 0
			}
			if fault < 5 {
				injections++
			}
			switch fault {
			case 0:
				victim.DropSends(1)
			case 1:
				victim.DeafToReads(1)
			case 2:
				clus.Nodes[host].DropSends(0.8)
			case 3:
				clus.IsolateNode(host)
			case 4:
				victim.DropSends(1) // swizzle two hosts, then release the second first
			}
			fmt.Fprintf(&schedule, "offset=%d fault=%d host=%d\n", offset, fault, host)
			paths := slices.Clone(peers) // includes any incarnation about to stop
			ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
			out := make(chan simnetResponse, count)
			for i := range count {
				q := Request{Key: strconv.Itoa(commands.Intn(8)), ID: uint64(offset + i + 1), Kind: Kind(commands.Intn(int(CAShlc) + 1))}
				q.Write = &Value{Key: q.Key, Value: []byte{byte(commands.Intn(3))}, Hlc: tube.HLC(q.ID), Vtyp: q.ID % 2}
				if q.Kind == CAShlc {
					q.Expect = lastObserved(history, q.Key)
				} else if commands.Intn(2) == 0 {
					q.Expect = &Value{Key: q.Key, Value: []byte{byte(commands.Intn(3))}, Hlc: tube.HLC(q.ID), Vtyp: q.ID % 2}
				}
				dest := commands.Intn(n)
				lose := q.Kind != Read && commands.Intn(5) == 0
				fmt.Fprintf(&schedule, "client=%d dest=%d lose=%t request=%+v\n", i, dest, lose, q)
				go func() { out <- simnetClient(ctx, paths, dest, i, q, lose, &clock) }()
			}
			hold := time.Duration(60+faults.Intn(280)) * time.Millisecond
			if fault == 4 {
				time.Sleep(hold / 2)
				other := peers[second].member.TubeClient()
				other.DropSends(1)
				time.Sleep(hold)
				if err := sim.RepairHost(other.MyPeer.BaseServerName, false, false, false, true); err != nil {
					cancel()
					t.Fatal(err)
				}
				fmt.Fprintf(&schedule, "staggered release member=%d before member=%d\n", second, host)
			}
			time.Sleep(hold)
			deliverBacklog := faults.Intn(2) == 0
			if err := sim.AllHealthy(true, deliverBacklog); err != nil {
				cancel()
				t.Fatal(err)
			}
			fmt.Fprintf(&schedule, "heal hold=%s release-backlog=%t\n", hold, deliverBacklog)
			// Replace an incarnation while client invocations can still be pending.
			if offset == (steps/n/2)*n {
				stops[host]()
				peers[host], stops[host] = startMember(t, clus, "replacement")
				defer stops[host]()
				fmt.Fprintf(&schedule, "replace host=%d\n", host)
			}
			for range count {
				var res simnetResponse
				select {
				case res = <-out:
				case <-ctx.Done():
					cancel()
					t.Fatalf("seed %d batch at offset %d exceeded its drain deadline", seed, offset)
				}
				if res.err != nil {
					cancel()
					for _, peer := range peers {
						r := peer.replica
						r.mu.Lock()
						c := r.cell(res.op.Input.(Request).Key)
						t.Logf("peer=%s open=%t observed=%+v installed=%+v grant=%+v tag=%v valid=%t votes=%v pending=%d", peer.member.Name, r.open(), r.observed, r.data, r.granted, c.tag, c.valid, c.acks, len(c.pending))
						r.mu.Unlock()
					}
					t.Fatalf("seed %d failed to drain client %d request %+v after %d attempts: %v", seed, res.op.ClientId, res.op.Input, res.attempts, res.err)
				}
				history = append(history, res.op)
				retries += res.attempts - 1
			}
			cancel()
			if len(history)%1000 == 0 && len(history) < steps {
				t.Logf("simnet seed=%d completed=%d/%d faults=%d retries=%d", seed, len(history), steps, injections, retries)
			}
		}
		for _, s := range peers {
			waitInstalled(t, s, n)
		}
		if len(history) != steps || injections == 0 {
			t.Fatalf("seed %d completed %d/%d operations with %d faults", seed, len(history), steps, injections)
		}
		histories := make(map[string][]porc.Operation)
		for _, op := range history {
			key := op.Input.(Request).Key
			histories[key] = append(histories[key], op)
		}
		// Observe the healed suffix at every member. These final reads
		// also expose lost acknowledged writes at the end of a history.
		for keyNum := range 8 {
			key := strconv.Itoa(keyNum)
			for i, s := range peers {
				q := Request{Key: key, ID: uint64(steps + 1 + n*keyNum + i)}
				op := porc.Operation{ClientId: i, Input: q, Call: clock.Add(1)}
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				r, err := s.Do(ctx, q)
				cancel()
				if err != nil {
					t.Fatalf("seed %d final read on %d key %s: %v", seed, i, key, err)
				}
				op.Output, op.Return = r, clock.Add(1)
				histories[key] = append(histories[key], op)
			}
		}
		for key, ops := range histories {
			if !porc.CheckOperations(registerModel, ops) {
				t.Fatalf("seed %d nonlinearizable history for key %q: %+v", seed, key, ops)
			}
		}
		t.Logf("simnet seed=%d operations=%d faults=%d retries=%d", seed, steps, injections, retries)
	})
}
