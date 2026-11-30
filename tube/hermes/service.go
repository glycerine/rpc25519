package hermes

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/glycerine/rpc25519/tube"
)

// Service runs on one membership incarnation. Each restart needs a fresh
// RMember. Attach after starting membership and before draining its upcalls.
type Service struct {
	replica   *Replica
	member    *tube.RMember
	store     ManifestStore
	transport *circuitPeer
	period    time.Duration
	outMu     sync.Mutex
	sender    context.Context
	started   bool
	out       map[string]*peerQueue
	writers   sync.WaitGroup
}

// A second data-plane instance under the same live Tube incarnation could
// bootstrap an old checkpoint and forget updates it has already ACKed.
var attachedMembers sync.Map // *tube.RMember -> struct{}

func Attach(ctx context.Context, m *tube.RMember, retry time.Duration) (*Service, error) {
	if m == nil || retry <= 0 {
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
	path, err := dataPath(m)
	if err == nil {
		err = r.openStore(path, m.Cfg.ClusterID, m.TableSpace, m.Cfg.NoDisk)
	}
	if err != nil {
		attachedMembers.Delete(m)
		return nil, err
	}
	s := &Service{replica: r, member: m, store: newTubeStore(m), period: retry}
	tr, err := startCircuitPeer(s)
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
		s.replica.stop()
		cancel()
		s.transport.close()
		wg.Wait()
		s.outMu.Lock()
		s.sender = nil
		s.outMu.Unlock()
		s.writers.Wait()
	}()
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
	loop(func(ctx context.Context) {
		// Per transport call deadlines let a dead donor yield to the next
		// member. Tube operations also receive the worker cancellation.
		_ = s.replica.reconcile(ctx, s.store, s.transport.Snapshot)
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
			v, err := roster(update)
			if err != nil {
				return err
			}
			s.replica.Observe(v)
		}
	}
}

// One writer per destination sends the receiver's ACKs directly to peers.
// Coalesce duplicate queued retries without serializing unrelated links.
type wireKey struct {
	epoch, version int64
	key            string
	tag            Tag
	kind           MessageKind
}
type peerQueue struct {
	queue   []Message
	pending map[wireKey]bool
}

func messageKey(m Message) wireKey {
	return wireKey{m.View.CzarLeaseEpoch, m.View.WithinCzarVersion, m.Key, m.Tag, m.Kind}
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
			q = &peerQueue{pending: make(map[wireKey]bool)}
			s.out[m.To] = q
			s.writers.Add(1)
			go s.writePeer(s.sender, m.To, q)
		}
		k := messageKey(m)
		if !q.pending[k] {
			q.pending[k] = true
			q.queue = append(q.queue, m)
		}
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
		m := q.queue[0]
		q.queue[0] = Message{}
		q.queue = q.queue[1:]
		delete(q.pending, messageKey(m))
		s.outMu.Unlock()
		v := s.replica.target()
		if name := v.Members[id]; name != "" && m.View.VersionEqual(&v.View) {
			_ = s.transport.Send(ctx, v.Routes[id], m)
		}
	}
}
func (s *Service) localTry(q Request) (Result, bool, error) {
	res, done, err := s.replica.Try(q)
	if err == nil && !done {
		s.emit(s.replica.admit(q.Key))
	}
	return res, done, err
}

// CAShlc swaps the value at key if its bytes, Vtyp, and Hlc all match expect.
// A nil expect matches absence. Retry the same operation with its original id.
func (s *Service) CAShlc(ctx context.Context, key string, id uint64, expect, write *Value) (Result, error) {
	return s.Do(ctx, Request{Key: key, ID: id, Kind: CAShlc, Expect: expect, Write: write})
}

// Do retries across the current membership until a response arrives or ctx
// expires. After a timeout retry the same immutable update with its original
// ID. Each new logical read needs a fresh ID.
func (s *Service) Do(ctx context.Context, q Request) (Result, error) {
	if err := q.prepare(); err != nil {
		return Result{}, err
	}
	tick := time.NewTicker(s.period)
	defer tick.Stop()
	for ctx.Err() == nil {
		wake := s.replica.changed()
		if got, done, err := s.localTry(q); err == nil && done {
			return got, nil
		}
		select {
		case <-ctx.Done():
			return Result{}, ctx.Err()
		case <-s.replica.failed:
			return Result{}, s.replica.storeErr
		case <-wake: // recheck a locally validated receipt or read
		case <-tick.C:
			v := s.replica.target()
			for _, id := range memberIDs(v) {
				if id == s.replica.id {
					continue
				}
				got, done, err := s.transport.Call(ctx, v.Routes[id], id, q)
				if err == nil && done {
					return got, nil
				}
			}
		}
	}
	return Result{}, ctx.Err()
}
