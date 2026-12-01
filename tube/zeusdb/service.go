package zeusdb

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"time"

	"github.com/glycerine/rpc25519/tube"
	"github.com/glycerine/rpc25519/tube/dbclient"
)

// Service owns one RMember incarnation. Run is the sole mutator of the
// data plane. Network and Raft waits stay outside its event loop.
type Service struct {
	id            string
	member        *tube.RMember
	disk          *replicaStore
	store         ManifestStore
	transport     *circuitPeer
	fetch         snapshotFunc // transport.snapshot, replaceable in tests
	period        time.Duration
	events        chan func()
	done          chan struct{}
	started       atomic.Bool
	observed      *Roster
	grant         tube.OperatingLeaseRenewal
	m             *machine
	storageErr    error
	activationErr error
}

var attached sync.Map

// Attach takes ownership of this dedicated RMember's membership upcalls.
// ZEUSDB_DATA_DIR overrides the independent local YogaDB directory.
func Attach(ctx context.Context, m *tube.RMember, retry time.Duration) (*Service, error) {
	if m == nil || retry <= 0 {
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
	path, err := dataPath(m)
	if err != nil {
		attached.Delete(m)
		return nil, err
	}
	disk, err := openStore(id, path, m.Cfg.ClusterID, m.TableSpace, m.Cfg.NoDisk)
	if err != nil {
		attached.Delete(m)
		return nil, err
	}
	s := &Service{id: id, member: m, disk: disk, store: newTubeStore(m), period: retry, events: make(chan func()), done: make(chan struct{})}
	s.transport, err = startCircuitPeer(s)
	if err != nil {
		disk.close()
		attached.Delete(m)
		return nil, err
	}
	s.fetch = s.transport.snapshot
	go func() {
		<-m.Czar.Halt.Done.Chan
		if s.started.CompareAndSwap(false, true) {
			close(s.done)
			s.transport.close()
			s.disk.close()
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
		s.disk.close()
	}()
	if err := dbclient.Serve(ctx, s.member.TubeClient().Srv, dbclient.Zeus, s.clientRequest); err != nil {
		return err
	}
	workers.Add(1)
	go func() {
		defer workers.Done()
		tick := time.NewTicker(s.period)
		defer tick.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-tick.C:
				err := s.reconcile(ctx)
				_ = s.onLoop(ctx, func() { s.activationErr = err })
			}
		}
	}()
	exchanges := make(map[string]*peerExchange)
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
		case g := <-s.member.OperatingLeaseRenewCh:
			if !g.Vers.CzarLeaseUntilTm.IsZero() && !g.Until.After(g.Vers.CzarLeaseUntilTm) &&
				(g.Vers.VersionGT(&s.grant.Vers) || g.Vers.VersionEqual(&s.grant.Vers) && g.Until.After(s.grant.Until)) {
				s.grant = g
			}
		case u := <-s.member.UpcallMembershipChangeCh:
			v, err := roster(u)
			if err != nil {
				// Fail closed without leaving: a grant for a view this
				// member has not adopted cannot open it.
				s.activationErr = err
				continue
			}
			if s.observed == nil || v.View.VersionGT(&s.observed.View) {
				clear(exchanges)
				s.observed = &v
				s.transport.retireAbsent(v.Members)
				if s.m != nil {
					s.m.abort(ErrUnavailable)
					s.m = nil
				}
			}
		case <-tick.C:
			retry = true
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
			s.sendPending(ctx, &workers, exchanges, retry)
		}
	}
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
		if !needed {
			continue
		}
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
