package zeusdb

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

// Service owns one RMember incarnation. Run is the sole mutator of the
// data plane. Network and Raft waits stay outside its event loop.
type Service struct {
	id            string
	member        *tube.RMember
	disk          *replicaStore
	transport     *circuitPeer
	ask           reportFunc  // transport.report, replaceable in tests
	pull          imageFunc   // transport.image, replaceable in tests
	sync          dirSyncFunc // transport.syncDir; nil where there is no directory to take
	period        time.Duration
	events        chan func()
	done          chan struct{}
	started       atomic.Bool
	observed      *Roster
	grant         tube.OperatingLeaseRenewal
	m             *machine
	storageErr    error
	activationErr error
	// ram replaces disk in a RAM-only replica; exactly one of them is set.
	ram *ramImage
	// sealed is the machine of the view this replica last installed, once a
	// newer view has deposed it. Nothing drives it again, so it is the image
	// the store holds, in memory: what this replica reports to a view
	// change, and what the next view's machine is built on.
	sealed *machine
	// plan is how the view of m was installed, for members that ask later.
	plan Plan
	// pages serves m's starting image to members that have to copy it.
	pages *imagePages
	// Directory sync (dirsync.go). giving: this replica's database is closed
	// while its directory is pushed to another member. taking: its store is
	// closed while its directory is replaced, and this is what it reports to
	// have held meanwhile. gate admits the one member asked to push.
	giving   bool
	taking   *Report
	gate     storesync.Gate
	lastSync syncStats
	// lastSnapshot is what the last pre-copy this replica gave cost it
	// (precopy.go).
	lastSnapshot storesync.SnapshotStats
	// snapshotLimit is the longest this member closes its database to give a
	// pre-copy; zero for no limit.
	snapshotLimit time.Duration
	// whileClosed, if set, runs while the database is closed for a
	// snapshot. Tests use it to make a snapshot take long.
	whileClosed func()
	// exchanges is the state of this member's exchange with each peer in
	// the current view. Only the event loop touches it.
	exchanges map[string]*peerExchange
}

// ConfigZeus configures the ZeusDB data plane of one replica. Everything
// about Tube membership, networking and clocks comes from the RMember.
type ConfigZeus struct {
	// Retry paces failed peer exchanges, retransmits outstanding work when a
	// peer stops advancing, and is how often a due view change is retried.
	// It must be positive.
	Retry time.Duration

	// RAM_only keeps the data plane in memory. No YogaDB store is opened, so
	// a slot is acknowledged without being written anywhere and a process
	// that stops takes its copy with it. Durability then rests on
	// replication alone, as in the published Zeus evaluation: a transaction
	// is in every member's memory before it is published, and a view change
	// recovers from the members that remain. Data is lost if every member of
	// a view stops before the next view is installed, and the tablespace then
	// stays closed: a restarted process holds nothing, and the membership
	// service vouches for no empty replica but the founder. It is meant for
	// comparing throughput against memory-only systems.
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

// ramImage is what a RAM-only replica has in place of its store's header.
type ramImage struct {
	view diskView
}

// header says which view this replica last installed, and as whom.
func (s *Service) header() diskView {
	switch {
	case s.disk != nil:
		return s.disk.view
	case s.ram != nil:
		return s.ram.view
	}
	return diskView{}
}

// image returns the sealed image of the last installed view: from the
// deposed machine if this process ran that view, otherwise from the store
// an earlier incarnation left. A replica that holds nothing has an empty one.
func (s *Service) image(full bool) (Snapshot, error) {
	switch {
	case s.sealed != nil:
		return s.sealed.image(full), nil
	case s.disk != nil:
		return s.disk.snapshot(full)
	}
	return Snapshot{Seen: map[string]uint64{}}, nil
}

// observe adopts a newer roster and deposes the machine of the view it
// replaces. It runs on the event loop and reports whether anything changed.
func (s *Service) observe(v Roster) bool {
	if s.observed != nil && !v.View.VersionGT(&s.observed.View) {
		return false
	}
	s.observed = &v
	s.transport.retireAbsent(v.Members)
	if s.m != nil {
		s.m.abort(ErrUnavailable)
		if s.m.err != nil {
			s.storageErr = s.m.err // its memory may be ahead of its store
		}
		// Sealed from here on: nothing drives a machine that is no longer
		// s.m. It is what this replica holds for the next view change.
		s.sealed = s.m
		s.m = nil
	}
	s.plan = Plan{}
	s.pages = nil
	return true
}

func (s *Service) closeStore() {
	if s.disk != nil {
		s.disk.close()
	}
}

var attached sync.Map

// Attach takes ownership of this dedicated RMember's membership upcalls.
// The replica is persistent unless cfg.RAM_only is set; ZEUSDB_DATA_DIR
// overrides the independent local YogaDB directory.
func Attach(ctx context.Context, m *tube.RMember, cfg ConfigZeus) (*Service, error) {
	if m == nil || cfg.Retry <= 0 {
		return nil, errors.New("invalid ZeusDB service configuration")
	}
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-m.Ready.Chan:
	}
	select {
	case <-m.Czar.Halt.ReqStop.Chan:
		return nil, ErrUnavailable
	default:
	}
	if _, ok := attached.LoadOrStore(m, true); ok {
		return nil, errors.New("ZeusDB already attached to this incarnation")
	}
	id := m.TubeClient().GetMyPeerDetail().PeerID
	s := &Service{id: id, member: m, period: cfg.Retry, events: make(chan func()), done: make(chan struct{}),
		snapshotLimit: cfg.PrecopyPause, exchanges: make(map[string]*peerExchange)}
	if cfg.PrecopyPause == 0 {
		s.snapshotLimit = storesync.DefaultSnapshotLimit
	} else if cfg.PrecopyPause < 0 {
		s.snapshotLimit = 0
	}
	if cfg.RAM_only {
		// Like a store that this incarnation has opened and not installed.
		s.ram = &ramImage{view: diskView{Cluster: m.Cfg.ClusterID, Tablespace: m.TableSpace, Joined: []string{id}}}
	} else {
		path, err := dataPath(m)
		if err == nil && !m.Cfg.NoDisk {
			// An earlier process may have stopped while taking a directory.
			err = storesync.Clean(path)
		}
		if err == nil {
			s.disk, err = openStore(id, path, m.Cfg.ClusterID, m.TableSpace, m.Cfg.NoDisk)
		}
		if err != nil {
			attached.Delete(m)
			return nil, err
		}
	}
	var err error
	s.transport, err = startCircuitPeer(s)
	if err != nil {
		s.closeStore()
		attached.Delete(m)
		return nil, err
	}
	s.ask, s.pull = s.transport.report, s.transport.image
	if s.disk != nil && s.disk.onDisk() {
		// The taking side of directory sync, and the giving side of
		// pre-copy for nodes that are about to join.
		err := s.startDirSync()
		if err == nil {
			err = s.servePrecopy()
		}
		if err != nil {
			s.transport.close()
			s.closeStore()
			attached.Delete(m)
			return nil, err
		}
		s.sync = s.transport.syncDir
	}
	go func() {
		<-m.Czar.Halt.Done.Chan
		if s.started.CompareAndSwap(false, true) {
			close(s.done)
			s.transport.close()
			s.closeStore()
		}
		attached.Delete(m)
	}()
	return s, nil
}
func (s *Service) fatal() error {
	if s.storageErr != nil {
		return s.storageErr
	}
	if s.m != nil {
		return s.m.err
	}
	return nil
}
func (s *Service) leased() bool {
	return s.m != nil && s.fatal() == nil && s.observed != nil && s.m.roster.View.VersionEqual(&s.observed.View) &&
		s.grant.Vers.VersionEqual(&s.observed.View) && time.Now().Before(s.grant.Until.Add(-s.member.ClockDriftBound))
}
func (s *Service) onLoop(ctx context.Context, fn func()) error {
	finished := make(chan struct{})
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-s.done:
		return ErrUnavailable
	case s.events <- func() { fn(); close(finished) }:
		// The unbuffered hand-off guarantees Run has received the closure.
		<-finished
		return nil
	}
}
func (s *Service) Run(ctx context.Context) error {
	if !s.started.CompareAndSwap(false, true) {
		return errors.New("ZeusDB service already started")
	}
	ctx, cancel := context.WithCancel(ctx)
	var workers sync.WaitGroup
	defer func() {
		// This incarnation cannot serve again. Publication needs every roster
		// member, so give up the seat now instead of blocking the others
		// until the czar notices a member that no longer acknowledges.
		s.member.Czar.Halt.RequestStop()
		if s.m != nil {
			s.m.abort(ErrUnavailable)
		}
		close(s.done)
		cancel()
		s.transport.close()
		workers.Wait()
		s.closeStore()
	}()
	if err := dbclient.Serve(ctx, s.member.TubeClient().Srv, dbclient.Zeus, s.clientRequest); err != nil {
		return err
	}
	workers.Add(1)
	go func() {
		defer workers.Done()
		tick := time.NewTicker(s.period)
		defer tick.Stop()
		precopyDropped := false
		for {
			select {
			case <-ctx.Done():
				return
			case <-tick.C:
				err := s.reconcile(ctx)
				var served string
				_ = s.onLoop(ctx, func() {
					s.activationErr = err
					if s.m != nil && !precopyDropped && s.disk != nil && s.disk.onDisk() {
						served = s.disk.path
					}
				})
				// A pre-copy made to join with has served, or was not
				// needed, once a view is installed. It is as large as the
				// store.
				if served != "" && storesync.DropPrecopy(served) == nil {
					precopyDropped = true
				}
			}
		}
	}()
	tick := time.NewTicker(s.period)
	defer tick.Stop()
	for {
		if err := s.fatal(); err != nil {
			return err
		}
		retry := false
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-s.member.Czar.Halt.ReqStop.Chan:
			return ErrUnavailable
		case f := <-s.events:
			f()
			// Take what else is already waiting before the pass below, so
			// that calls submitted together are admitted, and made durable,
			// together.
		waiting:
			for range window {
				select {
				case g := <-s.events:
					g()
				default:
					break waiting
				}
			}
		case g := <-s.member.OperatingLeaseRenewCh:
			s.takeGrant(g)
		case u := <-s.member.UpcallMembershipChangeCh:
			if !s.takeUpcall(u) {
				continue
			}
		case <-tick.C:
			retry = true
			if s.disk != nil {
				if err := s.disk.flushRetired(); err != nil {
					s.storageErr = err
				}
			}
		}
		if !s.leased() {
			continue
		}
		s.m.progress()
		if len(s.m.ids) == 1 {
			// Local acceptance is already unanimous in a singleton view.
			if s.m.seen[s.id] > s.m.val[s.id] {
				s.m.progress()
			}
		} else if s.leased() {
			s.sendPending(ctx, &workers, s.exchanges, retry)
		}
	}
}

// takeGrant and takeUpcall run on the event loop, for an operating grant and
// a membership upcall from the RMember. takeUpcall reports whether the
// upcall was a roster this member could read.
func (s *Service) takeGrant(g tube.OperatingLeaseRenewal) {
	if !g.Vers.CzarLeaseUntilTm.IsZero() && !g.Until.After(g.Vers.CzarLeaseUntilTm) &&
		(g.Vers.VersionGT(&s.grant.Vers) || g.Vers.VersionEqual(&s.grant.Vers) && g.Until.After(s.grant.Until)) {
		s.grant = g
	}
}

func (s *Service) takeUpcall(u *tube.PingReply) bool {
	v, err := roster(u)
	if err != nil {
		// Fail closed without leaving: a grant for a view this member has
		// not adopted cannot open it.
		s.activationErr = err
		return false
	}
	if s.observe(v) {
		clear(s.exchanges)
	}
	return true
}

// Within a view, these counters identify new work without rebuilding or
// comparing slot payloads. A peer reaching a new ownership phase can also
// make an outstanding slot that it previously declined installable.
type exchangeMarks struct {
	issued, published, ticket, directive, reached, peerReached uint64
}

type peerExchange struct {
	delivered exchangeMarks
	inFlight  bool
	failed    bool
	greeted   bool // the first exchange of a view has been sent
}

func (m *machine) needsExchange(to string, delivered exchangeMarks, retry bool) (exchangeMarks, bool) {
	peer := m.peers[to]
	marks := exchangeMarks{
		issued: m.seen[m.id], published: m.val[m.id], reached: m.reached(), peerReached: peer.Reached,
	}
	if to == m.driver {
		marks.ticket = m.request().Seq
	}
	if m.id == m.driver {
		marks.directive = m.directive
	}
	// Every peer hears a new phase, not only the driver: a requester whose
	// reserved slot arrived ahead of the grant resends once it learns that
	// this member has installed the generation.
	work := marks.issued > peer.Accepted || marks.published > peer.Validated ||
		marks.directive > peer.Reached || marks.ticket != 0 ||
		marks.reached > delivered.reached
	if _, heard := m.peers[to]; m.barrier && !heard {
		// Until this member has heard from to, it serves nothing. An
		// exchange, in either direction, is how each learns that the other
		// has installed the view.
		work = true
	}
	return marks, work && (marks != delivered || retry)
}

// Only the event loop accesses exchanges and the machine. While one RPC is
// in flight, further work accumulates in the machine's existing slot window.
func (s *Service) sendPending(ctx context.Context, workers *sync.WaitGroup, exchanges map[string]*peerExchange, retry bool) {
	m := s.m
	for _, id := range m.ids {
		if id == m.id {
			continue
		}
		peer := exchanges[id]
		if peer == nil {
			peer = &peerExchange{}
			exchanges[id] = peer
		}
		if retry {
			peer.failed = false
		}
		if peer.inFlight || peer.failed {
			continue
		}
		marks, needed := m.needsExchange(id, peer.delivered, retry)
		if _, heard := m.peers[id]; m.barrier && !heard && !peer.greeted {
			needed = true // the view's first exchange does not wait for a tick
		}
		if !needed {
			continue
		}
		peer.greeted = true
		pkt, addr := m.packet(id), m.roster.Routes[id]
		peer.inFlight = true
		workers.Go(func() {
			var reply Packet
			err := s.transport.rpc(ctx, id, addr, exchangeOp, pkt, &reply)
			_ = s.onLoop(ctx, func() {
				peer.inFlight = false
				if s.m != m {
					return
				}
				if err != nil || reply.From != id || reply.To != s.id || !reply.View.VersionEqual(&m.roster.View) {
					peer.failed = true
					return
				}
				if s.leased() {
					peer.delivered = marks
					m.receive(reply)
				}
			})
		})
	}
}

// Transact runs an ordered program atomically. ErrOutcomeUnknown (also
// returned with a context error after submission) permits a single effect
// from this invocation. Calling Transact again starts another transaction.
func (s *Service) Transact(ctx context.Context, tx Transaction) (Result, error) {
	program, keys, ro, err := tx.prepare()
	if err != nil {
		return Result{}, err
	}
	c := &call{tx: program, keys: keys, readOnly: ro, result: make(chan callResult, 1)}
	if err := s.onLoop(ctx, func() {
		if !s.leased() {
			c.result <- callResult{err: ErrUnavailable}
			return
		}
		s.m.queue = append(s.m.queue, c)
	}); err != nil {
		return Result{}, err
	}
	select {
	case got := <-c.result:
		return got.res, got.err
	case <-s.done:
		return Result{}, ErrOutcomeUnknown
	case <-ctx.Done():
		return Result{}, errors.Join(ctx.Err(), ErrOutcomeUnknown)
	}
}
