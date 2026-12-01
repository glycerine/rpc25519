package tube

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	rpc "github.com/glycerine/rpc25519"
)

// DatabaseRunner runs one dedicated database member until ctx is canceled.
// Report true after attaching and false when the service exits. A subsequent
// attempt always gets a fresh member incarnation.
type DatabaseRunner func(ctx context.Context, name string, host TubeConfig, report func(bool)) error

// SetDatabaseRunner installs the in-process services linked by cmd/tube.
// Set it before constructing or starting the Tube nodes that use cfg.
func (cfg *TubeConfig) SetDatabaseRunner(run DatabaseRunner) { cfg.runDatabase = run }

var launchNames = [...]string{"zeus", "hermes"} // stable wire order for Inspection.ServersLaunched

func databaseBit(name string) (uint32, error) {
	for i, candidate := range launchNames {
		if name == candidate {
			return 1 << i, nil
		}
	}
	return 0, fmt.Errorf("unknown database %q (use zeus or hermes)", name)
}

// LaunchedServerNames returns the locally running services in display order.
func (ins *Inspection) LaunchedServerNames() (names []string) {
	bits := ins.ServersLaunched
	for i, name := range launchNames {
		if bits&(1<<i) != 0 {
			names = append(names, name)
		}
	}
	return names
}

// Launch addresses one snapshot of the leader's connected replicas. A reply
// acknowledges local enrollment, which survives a restart of that node only.
func (s *Session) Launch(ctx context.Context, name string) error {
	if _, err := databaseBit(name); err != nil {
		return err
	}
	if s.cli == nil {
		return ErrNeedNewSession
	}
	if ctx == nil {
		ctx = s.ctx
	}
	ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	if err := s.prepareCommand(ctx); err != nil {
		return err
	}
	req := localLaunch{name: name, ctx: ctx, done: make(chan error, 1)}
	select {
	case s.cli.localLaunchCh <- req:
	case <-ctx.Done():
		return ctx.Err()
	case <-s.cli.Halt.ReqStop.Chan:
		return ErrShutDown
	}
	select {
	case err := <-req.done:
		return err
	case <-ctx.Done():
		return ctx.Err()
	case <-s.cli.Halt.ReqStop.Chan:
		return ErrShutDown
	}
}

// Resolve the current leader on the event loop without taking a state snapshot.
func (s *TubeNode) dispatchLaunch(req localLaunch) {
	if s.role == LEADER {
		s.launchOnLiveNodes(req.ctx, req.name, func(err error) { req.done <- err })
		return
	}
	peer := s.cktall[s.leaderID]
	if peer == nil || peer.ckt == nil || peer.ckt.IsClosed() {
		req.done <- ErrNeedNewSession
		return
	}
	ckt := peer.ckt
	go func() { req.done <- s.requestLaunch(req.ctx, ckt, LaunchClusterReq, req.name) }()
}

type localLaunch struct {
	name string
	ctx  context.Context
	done chan error
}

type launchWaiter struct {
	circuitID string
	done      chan error
}

type databaseLaunches struct {
	desired, started uint32 // local to the Tube event loop, never in a Raft snapshot
	running          atomic.Uint32
	pending          sync.Map // call ID -> launchWaiter; removed on reply, timeout, or disconnect
	ctx              context.Context
	cancel           context.CancelFunc
	workers          sync.WaitGroup
}

func launchMarker(dir, name string) string { return filepath.Join(dir, "launch."+name) }

func (s *TubeNode) initDatabaseLaunches(ctx context.Context) error {
	d := &s.databases
	if !s.cfg.NoDisk {
		for i, name := range launchNames {
			_, err := os.Stat(launchMarker(s.cfg.DataDir, name))
			if err == nil {
				d.desired |= 1 << i
			} else if !errors.Is(err, os.ErrNotExist) {
				return err
			}
		}
	}
	d.ctx, d.cancel = context.WithCancel(ctx)
	return nil
}

// Persist a local decision before acknowledging it. The marker is outside
// the replicated state and is never copied to new members by Raft catch-up.
func (s *TubeNode) acceptLaunch(name string) error {
	bit, err := databaseBit(name)
	if err != nil {
		return err
	}
	if s.databases.ctx == nil || s.parBlocked() || (!s.weAreMemberOfCurrentMC() && !s.amShadowReplica()) {
		return errors.New("database launch requires an active Tube voter or shadow")
	}
	if s.databases.desired&bit != 0 {
		return nil
	}
	if !s.cfg.NoDisk {
		f, err := os.OpenFile(launchMarker(s.cfg.DataDir, name), os.O_CREATE|os.O_WRONLY, 0600)
		if err != nil {
			return err
		}
		err = f.Sync()
		closeErr := f.Close()
		if err = errors.Join(err, closeErr); err != nil {
			return err
		}
		if err := parSyncDir(s.cfg.DataDir); err != nil {
			return err
		}
	}
	s.databases.desired |= bit
	s.startRequestedDatabases()
	return nil
}

func (s *TubeNode) startRequestedDatabases() {
	if s.databases.ctx == nil || s.parBlocked() || (!s.weAreMemberOfCurrentMC() && !s.amShadowReplica()) {
		return
	}
	d := &s.databases
	for i, name := range launchNames {
		bit := uint32(1) << i
		if (d.desired&^d.started)&bit == 0 {
			continue
		}
		d.started |= bit
		cfg := s.cfg
		cfg.MyName = s.name
		d.workers.Go(func() {
			report := func(up bool) {
				if up {
					d.running.Or(bit)
				} else {
					d.running.And(^bit)
				}
			}
			for delay := time.Second; d.ctx.Err() == nil; delay = min(2*delay, 30*time.Second) {
				err := cfg.runDatabase(d.ctx, name, cfg, report)
				report(false)
				if d.ctx.Err() != nil {
					return
				}
				alwaysPrintf("%s: %s service exited (%v), retrying in %s", cfg.MyName, name, err, delay)
				select {
				case <-d.ctx.Done():
					return
				case <-time.After(delay):
				}
			}
		})
	}
}

func (d *databaseLaunches) stop() {
	if d.cancel != nil {
		d.cancel()
		d.workers.Wait()
		d.cancel = nil
		d.started = 0
	}
}

// requestLaunch never redials. A captured circuit identifies one incarnation,
// even if a replacement node comes up at the same name and address.
func (s *TubeNode) requestLaunch(ctx context.Context, ckt *rpc.Circuit, op int, name string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	deadline, _ := ctx.Deadline()
	id := rpc.NewCallID("")
	w := launchWaiter{ckt.CircuitID, make(chan error, 1)}
	s.databases.pending.Store(id, w)
	defer s.databases.pending.Delete(id)
	f := s.newFrag()
	f.FragOp = op
	f.SetUserArg("call", id)
	f.SetUserArg("database", name)
	f.SetUserArg("peer", ckt.RemotePeerID)
	f.SetUserArg("expires", strconv.FormatInt(deadline.UnixNano(), 10))
	if _, err := ckt.SendOneWay(f, time.Until(deadline), 0); err != nil {
		return err
	}
	select {
	case err := <-w.done:
		return err
	case <-ctx.Done():
		return ctx.Err()
	case <-ckt.Context.Done():
		return errors.New("launch circuit closed")
	case <-s.Halt.ReqStop.Chan:
		return ErrShutDown
	}
}

func (s *TubeNode) handleLaunch(f *rpc.Fragment, ckt *rpc.Circuit) {
	id, _ := f.GetUserArg("call")
	if id == "" || ckt == nil {
		return
	}
	if f.FragOp == LaunchReply {
		value, ok := s.databases.pending.Load(id)
		if !ok {
			return
		}
		w := value.(launchWaiter)
		if w.circuitID != ckt.CircuitID {
			return
		}
		var err error
		if msg, _ := f.GetUserArg("error"); msg != "" {
			err = errors.New(msg)
		}
		select {
		case w.done <- err:
		default:
		}
		return
	}
	reply := func(err error) {
		ack := s.newFrag()
		ack.FragOp = LaunchReply
		ack.SetUserArg("call", id)
		if err != nil {
			ack.SetUserArg("error", err.Error())
		}
		_, _ = ckt.SendOneWay(ack, time.Second, 0)
	}
	name, _ := f.GetUserArg("database")
	target, _ := f.GetUserArg("peer")
	until, _ := f.GetUserArg("expires")
	ns, err := strconv.ParseInt(until, 10, 64)
	deadline := time.Unix(0, ns)
	if target != s.PeerID || err != nil || !time.Now().Before(deadline) {
		reply(errors.New("stale database launch request"))
		return
	}
	if f.FragOp == LaunchLocalReq {
		if ckt.RemoteServiceName != TUBE_REPLICA {
			reply(errors.New("expected launch from a Tube replica"))
			return
		}
		reply(s.acceptLaunch(name))
		return
	}
	ctx, cancel := context.WithDeadline(ckt.Context, deadline)
	s.launchOnLiveNodes(ctx, name, func(err error) { defer cancel(); reply(err) })
}

// Called on the Tube event loop. Freeze the eligible circuits before starting
// any network waits. Delayed log entries and future joins have no launch work.
func (s *TubeNode) launchOnLiveNodes(ctx context.Context, name string, reply func(error)) {
	if err := ctx.Err(); err != nil {
		reply(err)
		return
	}
	if s.role != LEADER || s.databases.ctx == nil || s.parBlocked() || !s.weAreMemberOfCurrentMC() {
		reply(errors.New("launch requires a Tube leader with embedded databases"))
		return
	}
	if _, err := databaseBit(name); err != nil {
		reply(err)
		return
	}
	var targets []*rpc.Circuit
	for peer, remote := range s.cktAllByName {
		if peer == s.name || !remote.isReplica() || !remote.up() || remote.ckt == nil || remote.ckt.IsClosed() {
			continue
		}
		if hasLaunchMember(s.state.MC, peer) || hasLaunchMember(s.state.ShadowReplicas, peer) {
			targets = append(targets, remote.ckt)
		}
	}
	localErr := s.acceptLaunch(name)
	s.databases.workers.Go(func() {
		ctx, cancel := context.WithCancel(ctx)
		defer cancel()
		stop := context.AfterFunc(s.databases.ctx, cancel)
		defer stop()
		results := make(chan error, len(targets))
		for _, ckt := range targets {
			go func() {
				err := s.requestLaunch(ctx, ckt, LaunchLocalReq, name)
				if err != nil {
					err = fmt.Errorf("%s: %w", ckt.RemotePeerName, err)
				}
				results <- err
			}()
		}
		var problems []string
		if localErr != nil {
			problems = append(problems, fmt.Sprintf("%s: %v", s.name, localErr))
		}
		for range targets {
			if err := <-results; err != nil {
				problems = append(problems, err.Error())
			}
		}
		if len(problems) > 0 {
			slices.Sort(problems)
			reply(fmt.Errorf("launch %s: %s", name, strings.Join(problems, ", ")))
			return
		}
		reply(nil)
	})
}

func hasLaunchMember(mc *MemberConfig, name string) bool {
	if mc == nil || mc.PeerNames == nil {
		return false
	}
	_, ok := mc.PeerNames.Get2(name)
	return ok
}
