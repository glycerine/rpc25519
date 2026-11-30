package revamp

import (
	"bytes"
	"context"
	"encoding/gob"
	"errors"
	"fmt"
	"net/http"
	"sync"
	"time"

	"github.com/glycerine/rpc25519/tube"
)

// Transport routes to a name from the Tube roster. Call and Snapshot must
// verify the destination incarnation even when a name or address is reused.
type Transport interface {
	Send(context.Context, string, Message) error
	Call(context.Context, string, string, Request) (Result, bool, error)
	Snapshot(context.Context, string, string, tube.RMVersionTuple) (SnapshotReply, error)
}

// Service runs on one membership incarnation. Each restart needs a fresh
// RMember. Attach after starting membership and before draining its upcalls.
type Service struct {
	replica   *Replica
	member    *tube.RMember
	store     ManifestStore
	transport Transport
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

func Attach(ctx context.Context, m *tube.RMember, tr Transport, retry time.Duration) (*Service, error) {
	if m == nil || tr == nil || retry <= 0 {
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
	go func() {
		<-m.Czar.Halt.Done.Chan
		attachedMembers.Delete(m)
	}()
	return &Service{replica: r, member: m, store: newTubeStore(m), transport: tr, period: retry}, nil
}

// Run owns both RMember upcall channels. Storage and network stalls cannot
// prevent the membership consumer from sealing the old view.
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
		s.replica.expire()
		cancel()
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
			_ = s.transport.Send(ctx, name, m)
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

// Do retries across the current membership until a response arrives or ctx
// expires. After a timeout retry the same immutable update with its original
// ID. Each new logical read needs a fresh ID.
func (s *Service) Do(ctx context.Context, q Request) (Result, error) {
	if err := q.check(); err != nil {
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
		case <-wake: // recheck a locally validated receipt or read
		case <-tick.C:
			v := s.replica.target()
			for _, id := range memberIDs(v) {
				if id == s.replica.id {
					continue
				}
				got, done, err := s.transport.Call(ctx, v.Members[id], id, q)
				if err == nil && done {
					return got, nil
				}
			}
		}
	}
	return Result{}, ctx.Err()
}

type wireCall struct {
	To      string
	Method  string
	Msg     Message
	Request Request
	Source  tube.RMVersionTuple
}
type wireReply struct {
	Snapshot SnapshotReply
	Result   Result
	Done     bool
}

// ServeHTTP implements the peer endpoint. Mount it on a trusted peer
// listener. HTTPTransport accepts an application-configured mTLS client.
func (s *Service) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "POST required", http.StatusMethodNotAllowed)
		return
	}
	var in wireCall
	if err := gob.NewDecoder(r.Body).Decode(&in); err != nil {
		http.Error(w, "invalid Hermes RPC", http.StatusBadRequest)
		return
	}
	if in.To != s.replica.id {
		http.Error(w, "incarnation changed", http.StatusConflict)
		return
	}
	var out wireReply
	switch in.Method {
	case "deliver":
		s.emit(s.replica.Deliver(in.Msg))
	case "snapshot":
		out.Snapshot = s.replica.snapshot(in.Source)
	case "try":
		var err error
		out.Result, out.Done, err = s.localTry(in.Request)
		if err != nil {
			http.Error(w, err.Error(), http.StatusServiceUnavailable)
			return
		}
	default:
		http.Error(w, "unknown Hermes RPC", http.StatusBadRequest)
		return
	}
	w.Header().Set("Content-Type", "application/octet-stream")
	_ = gob.NewEncoder(w).Encode(out)
}

// HTTPTransport separates address lookup from membership. Endpoints maps
// Tube member names to HTTP(S) URLs. Membership admission uses Tube IDs.
type HTTPTransport struct {
	Client    *http.Client
	Endpoints map[string]string
	Timeout   time.Duration
}

func (h *HTTPTransport) rpc(ctx context.Context, name string, in wireCall) (wireReply, error) {
	var out wireReply
	url := h.Endpoints[name]
	if url == "" {
		return out, fmt.Errorf("no route for member %q", name)
	}
	wait := h.Timeout
	if wait <= 0 {
		wait = time.Second
	}
	ctx, cancel := context.WithTimeout(ctx, wait)
	defer cancel()
	var body bytes.Buffer
	if err := gob.NewEncoder(&body).Encode(in); err != nil {
		return out, err
	}
	q, err := http.NewRequestWithContext(ctx, http.MethodPost, url, &body)
	if err != nil {
		return out, err
	}
	client := h.Client
	if client == nil {
		client = http.DefaultClient
	}
	resp, err := client.Do(q)
	if err != nil {
		return out, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return out, fmt.Errorf("peer %s returned %s", name, resp.Status)
	}
	err = gob.NewDecoder(resp.Body).Decode(&out)
	return out, err
}

func (h *HTTPTransport) Send(ctx context.Context, name string, m Message) error {
	_, e := h.rpc(ctx, name, wireCall{To: m.To, Method: "deliver", Msg: m})
	return e
}
func (h *HTTPTransport) Call(ctx context.Context, name, id string, q Request) (Result, bool, error) {
	a, e := h.rpc(ctx, name, wireCall{To: id, Method: "try", Request: q})
	return a.Result, a.Done, e
}
func (h *HTTPTransport) Snapshot(ctx context.Context, id, name string, v tube.RMVersionTuple) (SnapshotReply, error) {
	a, e := h.rpc(ctx, name, wireCall{To: id, Method: "snapshot", Source: v})
	return a.Snapshot, e
}
