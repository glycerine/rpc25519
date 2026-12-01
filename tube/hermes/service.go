package hermes

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"time"

	"github.com/glycerine/rpc25519/tube"
	"github.com/glycerine/rpc25519/tube/dbclient"
	"github.com/glycerine/rpc25519/tube/storesync"
)

// errorBox lets an atomic.Value hold a nil error.
type errorBox struct{ err error }

// activationErr is why the last attempt to install the observed view did
// not finish, or nil.
func (s *Service) activationErr() error {
	if box, ok := s.activation.Load().(errorBox); ok {
		return box.err
	}
	return nil
}

// Service runs on one membership incarnation. Each restart needs a fresh
// RMember. Attach after starting membership and before draining its upcalls.
type Service struct {
	replica   *Replica
	member    *tube.RMember
	transport *circuitPeer
	period    time.Duration
	// gate admits jsync circuits from the one member this replica has asked
	// for its store directory (dirsync.go).
	gate storesync.Gate
	// snapshotLimit is the longest this member closes its database to give a
	// pre-copy (precopy.go); zero for no limit.
	snapshotLimit time.Duration
	// activation holds the outcome of the last view-change attempt.
	activation atomic.Value // errorBox
	outMu      sync.Mutex
	sender     context.Context
	started    bool
	out        map[string]*peerQueue
	writers    sync.WaitGroup
}

// A second data-plane instance under the same live Tube incarnation could
// bootstrap an old checkpoint and forget updates it has already ACKed.
var attachedMembers sync.Map // *tube.RMember -> struct{}

// ConfigHermes configures the Hermes data plane of one replica. Everything
// about Tube membership, networking and clocks comes from the RMember.
type ConfigHermes struct {
	// Retry is how often the replica replays stalled invalidations, retries
	// a view change that is due, and forwards a waiting client call to other
	// members. It must be positive.
	Retry time.Duration

	// RAM_only keeps the data plane in memory. No YogaDB store is opened, so
	// an acceptance is acknowledged without being written anywhere and a
	// process that stops takes its copy with it. Durability then rests on
	// replication alone, as in the published Hermes evaluation: an update is
	// in every member's memory before it is acknowledged to a client, and a
	// view change takes its image from a surviving member. Data is lost if
	// every member of a view stops before the next view is installed, and
	// the tablespace then stays closed: a restarted process holds nothing,
	// and the membership service vouches for no empty replica but the
	// founder. It is meant for comparing throughput against memory-only
	// systems.
	RAM_only bool

	// PrecopyPause is the longest this member keeps its database closed to
	// make the snapshot that a node about to join pre-copies (precopy.go).
	// The member answers nothing in that time, and every write in the
	// tablespace waits for it. Where the filesystem can clone files (APFS,
	// btrfs, XFS made with reflink=1) a snapshot takes milliseconds whatever
	// the size of the store, and this never matters. Where it cannot, the
	// files are copied, and a store too large to copy in this time is not
	// given: the node that asked joins without a pre-copy. Zero means
	// storesync.DefaultSnapshotLimit; negative means no limit.
	PrecopyPause time.Duration
}

// Attach binds a Hermes replica to a started RMember. The replica is
// persistent unless cfg.RAM_only is set; HERMES_DATA_DIR and the RMember's
// DataDir choose where.
func Attach(ctx context.Context, m *tube.RMember, cfg ConfigHermes) (*Service, error) {
	if m == nil || cfg.Retry <= 0 {
		return nil, errors.New("invalid Hermes service configuration")
	}
	select {
	case <-m.Ready.Chan:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	r, err := NewReplica(m.TubeClient().GetMyPeerDetail().PeerID, m.ClockDriftBound, time.Now)
	if err != nil {
		return nil, err
	}
	select {
	case <-m.Czar.Halt.ReqStop.Chan:
		return nil, ErrUnavailable
	default:
	}
	if _, exists := attachedMembers.LoadOrStore(m, struct{}{}); exists {
		return nil, errors.New("a Hermes replica already owns this Tube incarnation")
	}
	// Nothing is served in a view until every member has installed it.
	r.barrier = true
	if !cfg.RAM_only {
		path, err := dataPath(m)
		if err == nil && !m.Cfg.NoDisk {
			// An earlier process may have stopped while taking a directory.
			err = storesync.Clean(path)
		}
		if err == nil {
			err = r.openStore(path, m.Cfg.ClusterID, m.TableSpace, m.Cfg.NoDisk)
		}
		if err != nil {
			attachedMembers.Delete(m)
			return nil, err
		}
	}
	s := &Service{replica: r, member: m, period: cfg.Retry, snapshotLimit: cfg.PrecopyPause}
	if cfg.PrecopyPause == 0 {
		s.snapshotLimit = storesync.DefaultSnapshotLimit
	} else if cfg.PrecopyPause < 0 {
		s.snapshotLimit = 0
	}
	tr, err := startCircuitPeer(s)
	if err == nil && r.disk != nil && r.disk.onDisk() {
		// The taking side of directory sync. The gate admits only the
		// member this replica has asked for its directory.
		if err = storesync.Listen(m.TubeClient().Srv, syncServicePrefix+r.id, &s.gate); err != nil {
			tr.close()
		}
		// And the giving side of pre-copy, for nodes that are about to join.
		if err == nil {
			if err = s.servePrecopy(tr.local.BaseServerName); err != nil {
				tr.close()
			}
		}
	}
	if err != nil {
		r.stop()
		attachedMembers.Delete(m)
		return nil, err
	}
	s.transport = tr
	go func() {
		<-m.Czar.Halt.Done.Chan
		r.stop()
		attachedMembers.Delete(m)
	}()
	return s, nil
}

// Run owns both RMember upcall channels and closes the local store on exit.
func (s *Service) Run(ctx context.Context) error {
	ctx, cancel := context.WithCancel(ctx)
	var wg sync.WaitGroup
	s.outMu.Lock()
	if s.started {
		s.outMu.Unlock()
		cancel()
		return errors.New("Hermes service is already running")
	}
	s.started = true
	s.sender = ctx
	s.out = make(map[string]*peerQueue)
	s.outMu.Unlock()
	defer func() {
		// This incarnation cannot serve again, and no update commits without
		// every roster member's ACK. Give up the seat now instead of blocking
		// the others until the czar notices a member that no longer answers.
		s.member.Czar.Halt.RequestStop()
		s.replica.stop()
		cancel()
		s.transport.close()
		wg.Wait()
		s.outMu.Lock()
		s.sender = nil
		s.outMu.Unlock()
		s.writers.Wait()
	}()
	if err := dbclient.Serve(ctx, s.member.TubeClient().Srv, dbclient.Hermes, s.clientRequest); err != nil {
		return err
	}
	loop := func(work func(context.Context)) {
		wg.Add(1)
		go func() {
			defer wg.Done()
			tick := time.NewTicker(s.period)
			defer tick.Stop()
			for {
				select {
				case <-ctx.Done():
					return
				case <-tick.C:
					work(ctx)
				}
			}
		}()
	}
	loop(func(ctx context.Context) { s.emit(s.replica.Tick()) })
	net := recovery{ask: s.transport.report, pull: s.transport.image}
	var precopyBeside string // the store directory, until a view is installed
	if d := s.replica.disk; d != nil && d.onDisk() {
		precopyBeside = d.path
		net.sync = s.transport.syncDir
		net.expect = func(id string) {
			if id != "" {
				id = syncServicePrefix + id
			}
			s.gate.Expect(id)
		}
	}
	loop(func(ctx context.Context) {
		// A view change, if one is due, and then the greetings that lift
		// the view's barrier. Per call deadlines let a member that does not
		// answer yield to the next.
		s.activation.Store(errorBox{s.replica.reconcile(ctx, net)})
		if precopyBeside != "" && s.replica.installed() {
			// A pre-copy made to join with has served, or was not needed.
			// It is as large as the store.
			if storesync.DropPrecopy(precopyBeside) == nil {
				precopyBeside = ""
			}
		}
		v, ids := s.replica.unheard()
		for _, id := range ids {
			if s.transport.hello(ctx, id, v.Routes[id], v.View) {
				s.replica.greet(id, v.View)
			}
		}
	})
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-s.replica.failed:
			return s.replica.storeErr
		case <-s.member.Czar.Halt.ReqStop.Chan:
			return ErrUnavailable
		case grant := <-s.member.OperatingLeaseRenewCh:
			s.replica.Renew(grant)
		case update := <-s.member.UpcallMembershipChangeCh:
			s.observe(update)
		}
	}
}

// observe takes a membership upcall.
func (s *Service) observe(update *tube.PingReply) {
	v, err := roster(update)
	if err != nil {
		// Fail closed without leaving: a grant for a view this replica
		// has not adopted cannot open it.
		return
	}
	s.replica.Observe(v)
	s.transport.retireAbsent(v.Members)
}

// One writer per destination sends the receiver's ACKs directly to peers.
// A stalled link needs only the newest INV, ACK and VAL for each key.
type wireKey struct {
	key  string
	kind MessageKind
}
type peerQueue struct {
	queue   []wireKey
	pending map[wireKey]Message
}

func (q *peerQueue) enqueue(m Message) {
	k := wireKey{m.Key, m.Kind}
	if old, ok := q.pending[k]; ok {
		view := m.View.VersionCompare(&old.View)
		if view < 0 || view == 0 && !m.Tag.after(old.Tag) {
			return
		}
	} else {
		q.queue = append(q.queue, k)
	}
	q.pending[k] = m
}

func (s *Service) emit(batch []Message) {
	if len(batch) == 0 {
		return
	}
	s.outMu.Lock()
	defer s.outMu.Unlock()
	if s.sender == nil || s.sender.Err() != nil {
		return
	}
	for _, m := range batch {
		q := s.out[m.To]
		if q == nil {
			q = &peerQueue{pending: make(map[wireKey]Message)}
			s.out[m.To] = q
			s.writers.Add(1)
			go s.writePeer(s.sender, m.To, q)
		}
		q.enqueue(m)
	}
}
func (s *Service) writePeer(ctx context.Context, id string, q *peerQueue) {
	defer s.writers.Done()
	for {
		s.outMu.Lock()
		if ctx.Err() != nil || len(q.queue) == 0 {
			delete(s.out, id)
			s.outMu.Unlock()
			return
		}
		k := q.queue[0]
		m := q.pending[k]
		q.queue[0] = wireKey{}
		q.queue = q.queue[1:]
		delete(q.pending, k)
		s.outMu.Unlock()
		v := s.replica.target()
		if name := v.Members[id]; name != "" && m.View.VersionEqual(&v.View) {
			_ = s.transport.Send(ctx, v.Routes[id], m)
		}
	}
}
func (s *Service) localTry(q Request, base *uint64) (Result, bool, error) {
	res, done, err := s.replica.try(q, base)
	if err == nil && !done {
		s.emit(s.replica.admit(q.Key))
	}
	return res, done, err
}

// CAShlc swaps the value at key if its bytes, Vtyp, and Hlc all match expect.
// A nil expect matches absence.
func (s *Service) CAShlc(ctx context.Context, key string, id uint64, expect, write *Value) (Result, error) {
	return s.Do(ctx, Request{Key: key, ID: id, Kind: CAShlc, Expect: expect, Write: write})
}

// Do pins automatic update retries to the revision selected on admission.
// ErrOutcomeUnknown or a timeout may follow a successful mutation. Starting
// another unpinned call after such an error can perform the mutation again.
//
// A read's ID is not used: each call to Do is one read invocation and gets
// its own handle, so it can never collect a reply that a replica parked for
// an earlier read of the same key.
func (s *Service) Do(ctx context.Context, q Request) (Result, error) {
	return s.do(ctx, q, nil)
}
func (s *Service) do(ctx context.Context, q Request, base *uint64) (Result, error) {
	if err := q.prepare(); err != nil {
		return Result{}, err
	}
	q = q.clone()
	if q.Kind == Read {
		id, err := randomID()
		if err != nil {
			return Result{}, err
		}
		q.ID = id
	}
	explicit := base != nil
	tick := time.NewTicker(s.period)
	defer tick.Stop()
	// Only a certified different winner at exactly base+1 proves an attempt
	// lost. An unpinned caller can then safely start from a fresh revision,
	// and does so at once: the replica that reported the conflict is already
	// Valid at the next revision and no further wake-up is coming.
	lost := func(err error) bool {
		if errors.Is(err, errConflict) && !explicit {
			base = nil
			return true
		}
		return false
	}
	// A defect in the request, a definitive conflict for a pinned caller and
	// an unknown outcome end the call. Anything else is worth another try.
	final := func(err error) bool {
		var bad *requestError
		return errors.Is(err, errConflict) || errors.Is(err, ErrOutcomeUnknown) || errors.As(err, &bad)
	}
	for ctx.Err() == nil {
		wake := s.replica.changed()
		if q.Kind != Read {
			if err := s.replica.reused(q); err != nil {
				return Result{}, err
			}
			if base == nil {
				if rev, ok := s.replica.revision(q.Key); ok {
					base = &rev
				}
			}
		}
		if q.Kind == Read || base != nil {
			got, done, err := s.localTry(q, base)
			switch {
			case lost(err):
				continue
			case final(err):
				return Result{}, err
			case err == nil && done:
				return got, nil
			}
		}
		select {
		case <-ctx.Done():
			return Result{}, ctx.Err()
		case <-s.replica.failed:
			return Result{}, s.replica.storeErr
		case <-wake:
		case <-tick.C:
			v := s.replica.target()
		forward:
			for _, id := range memberIDs(v) {
				if id == s.replica.id {
					continue
				}
				if q.Kind != Read && base == nil {
					rev, ok := s.transport.revision(ctx, v.Routes[id], id, q.Key)
					if !ok {
						continue
					}
					base = &rev
				}
				got, done, err := s.transport.Call(ctx, v.Routes[id], id, q, base)
				switch {
				case lost(err):
					break forward
				case final(err):
					return Result{}, err
				case err == nil && done:
					return got, nil
				}
			}
		}
	}
	return Result{}, ctx.Err()
}
