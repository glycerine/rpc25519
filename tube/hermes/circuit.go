package hermes

import (
	"context"
	"encoding/binary"
	"errors"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	rpc "github.com/glycerine/rpc25519"
	"github.com/glycerine/rpc25519/tube"
	"github.com/glycerine/rpc25519/tube/storesync"
)

// A member's application peer shares the Tube client's rpc25519 server.
// Naming the service for the Tube incarnation binds both ends even if a
// server address is reused. Each direction reuses its own outbound circuit.
const servicePrefix = "hermes-"

const (
	deliverOp = iota + 7
	tryOp
	resultOp
	pendingOp
	revisionOp
	conflictOp
	unknownOp
	rejectOp // the request itself is defective; its payload says why

	// View changes (membership.go, dirsync.go).
	reportOp // what a replica holds when a view change reaches it
	imageOp  // one page of the image a view starts from
	syncOp   // push your store directory to me
	helloOp  // I have installed this view; have you?
	replyOp  // the answer to one of the four above
)

// recoveryTimeout bounds a report, an image page or a greeting. They carry
// more than a protocol message and are not retried within a call.
const recoveryTimeout = 10 * time.Second

const circuitTimeout = time.Second

// errLinkDown is a transport condition: no usable circuit to that peer right
// now. It says nothing about the peer's lease or data view.
var errLinkDown = errors.New("Hermes peer circuit is not available")

type circuitPeer struct {
	svc    *Service
	local  *rpc.LocalPeer
	ctx    context.Context
	cancel context.CancelFunc
	mu     sync.Mutex
	links  map[string]*peerLink
}

type peerLink struct {
	ready   chan struct{} // closed once the dial has either installed ckt or failed
	ckt     *rpc.Circuit
	client  *rpc.Client // the connection this link owns
	ctx     context.Context
	stop    context.CancelFunc
	err     error
	waiting sync.Map // request token -> chan *rpc.Fragment
	// silentSince is when the oldest request since the peer last answered
	// was sent, in Unix nanoseconds, or zero if none is outstanding.
	silentSince atomic.Int64
}

func startCircuitPeer(s *Service) (*circuitPeer, error) {
	node := s.member.TubeClient()
	ctx, cancel := context.WithCancel(node.MyPeer.Ctx)
	p := &circuitPeer{svc: s, ctx: ctx, cancel: cancel, links: make(map[string]*peerLink)}
	service := servicePrefix + s.replica.id
	api := node.Srv.PeerAPI
	if err := api.RegisterPeerServiceFunc(service, p.serve); err != nil {
		cancel()
		return nil, err
	}
	local, err := api.StartLocalPeer(ctx, service, "", nil, node.MyPeer.PeerName, true)
	if err != nil {
		cancel()
		return nil, err
	}
	p.local = local
	return p, nil
}

func (p *circuitPeer) close() {
	p.cancel()
	p.local.Close()
}

func (p *circuitPeer) serve(local *rpc.LocalPeer, ctx context.Context, incoming <-chan *rpc.Circuit) error {
	var wg sync.WaitGroup
	defer wg.Wait()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-p.ctx.Done():
			return p.ctx.Err()
		case <-local.Halt.ReqStop.Chan:
			return ErrUnavailable
		case c := <-incoming:
			wg.Add(1)
			go func() {
				defer wg.Done()
				defer c.Close(nil)
				for {
					select {
					case f := <-c.Reads:
						if f == nil || !p.receive(c, f) {
							return
						}
					case <-c.Errors:
						return
					case <-c.Halt.ReqStop.Chan:
						return
					case <-ctx.Done():
						return
					case <-local.Halt.ReqStop.Chan:
						return
					case <-p.ctx.Done():
						return
					}
				}
			}()
		}
	}
}

// INV, ACK and VAL are one-way fragments. Reply only to a client attempt
// or snapshot request, and return it along the circuit that issued it.
func (p *circuitPeer) receive(c *rpc.Circuit, f *rpc.Fragment) bool {
	if f.FragOp == 0 { // circuit establishment
		return true
	}
	s := p.svc
	if f.ToPeerServiceName != servicePrefix+s.replica.id || f.FromPeerServiceName != c.RemoteServiceName {
		return false
	}
	var reply []byte
	var err error
	op := pendingOp
	from := strings.TrimPrefix(c.RemoteServiceName, servicePrefix)
	switch f.FragOp {
	case deliverOp:
		var m Message
		if tail, err := m.UnmarshalMsg(f.Payload); err != nil || len(tail) != 0 ||
			c.RemoteServiceName != servicePrefix+m.From || m.To != s.replica.id {
			return false
		}
		s.emit(s.replica.Deliver(m))
		return true
	case tryOp:
		var attempt PeerRequest
		if tail, err := attempt.UnmarshalMsg(f.Payload); err != nil || len(tail) != 0 {
			return false
		}
		q := attempt.Command
		if q.Kind != Read && attempt.Revision == nil {
			return false
		}
		res, done, e := s.localTry(q, attempt.Revision)
		var bad *requestError
		switch {
		case errors.Is(e, errConflict):
			op = conflictOp
		case errors.Is(e, ErrOutcomeUnknown):
			op = unknownOp
		case errors.As(e, &bad):
			op, reply = rejectOp, []byte(bad.msg)
		case done && e == nil:
			op = resultOp
			reply, err = res.MarshalMsg(nil)
		}
	case revisionOp:
		if revision, ok := s.replica.revision(string(f.Payload)); ok {
			op, reply = revisionOp, binary.BigEndian.AppendUint64(nil, revision)
		}
	case reportOp:
		var q ReportRequest
		if tail, err := q.UnmarshalMsg(f.Payload); err != nil || len(tail) != 0 {
			return false
		}
		if rep, ok := s.replica.report(from, q); ok {
			op = replyOp
			reply, err = rep.MarshalMsg(nil)
		}
	case imageOp:
		var q ImageRequest
		if tail, err := q.UnmarshalMsg(f.Payload); err != nil || len(tail) != 0 {
			return false
		}
		if page, ok := s.replica.page(from, q); ok {
			op = replyOp
			reply, err = page.MarshalMsg(nil)
		}
	case syncOp:
		var q SyncRequest
		if tail, err := q.UnmarshalMsg(f.Payload); err != nil || len(tail) != 0 {
			return false
		}
		if done, ok := p.give(from, q); ok {
			op = replyOp
			reply, err = done.MarshalMsg(nil)
		}
	case helloOp:
		var v tube.RMVersionTuple
		if tail, err := v.UnmarshalMsg(f.Payload); err != nil || len(tail) != 0 {
			return false
		}
		if s.replica.greet(from, v) {
			op = replyOp
		}
	default:
		return false
	}
	if err != nil {
		return false
	}
	return sendFragment(c, op, f.FragSubject, reply) == nil
}

func sendFragment(c *rpc.Circuit, op int, token string, payload []byte) error {
	f := c.LpbFrom.NewFragment()
	f.FragOp, f.FragSubject, f.Payload = op, token, payload
	_, err := c.SendOneWay(f, circuitTimeout, 0)
	return err
}

func (p *circuitPeer) link(ctx context.Context, id, addr string) (*peerLink, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if addr == "" || p.ctx.Err() != nil {
		return nil, errLinkDown
	}
	p.mu.Lock()
	l := p.links[id]
	if l != nil {
		p.mu.Unlock()
		select {
		case <-l.ready:
			return l, l.err
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-p.ctx.Done():
			return nil, errLinkDown
		}
	}
	life, stop := context.WithCancel(p.ctx)
	l = &peerLink{ready: make(chan struct{}), ctx: life, stop: stop}
	p.links[id] = l
	p.mu.Unlock()

	wait := circuitTimeout
	if deadline, ok := ctx.Deadline(); ok {
		wait = min(wait, time.Until(deadline))
	}
	if wait <= 0 {
		l.err = context.DeadlineExceeded
	} else {
		dialCtx, endDial := context.WithTimeout(life, wait)
		l.ckt, l.client, l.err = p.dial(dialCtx, life, id, addr)
		endDial()
	}
	if l.err != nil {
		stop()
		p.forget(id, l)
	} else {
		go p.readReplies(id, l)
	}
	close(l.ready)
	return l, l.err
}

// Each outgoing circuit owns its physical client. The member's shared server
// finds a connection to a peer by its address, and after that peer's process
// has restarted it can find the dead connection of the earlier process: a
// node that came back under its name could then not be reached at all. A
// client dialed for this link reaches whoever listens there now, and closing
// it disturbs nobody else, Tube's own circuits included.
func (p *circuitPeer) dial(ctx, life context.Context, id, addr string) (*rpc.Circuit, *rpc.Client, error) {
	endpoint, err := url.Parse(addr)
	if err != nil || endpoint.Host == "" {
		return nil, nil, errLinkDown
	}
	node := p.svc.member.TubeClient()
	cfg := *node.Srv.GetConfig()
	cfg.BaseServerName = p.local.BaseServerName
	cfg.BaseServerAddr = node.Srv.LocalNetAddr().String()
	cfg.ClientDialToHostPort = endpoint.Host
	cfg.ConnectTimeout = circuitTimeout
	cli, err := rpc.NewClient("hermes-"+rpc.NewCallID("peer"), &cfg)
	if err != nil {
		return nil, nil, err
	}
	if err = cli.StartWithCtx(ctx); err != nil {
		cli.Close()
		return nil, nil, err
	}
	name := servicePrefix + p.svc.replica.id
	if err = cli.PeerAPI.RegisterPeerServiceFunc(name, p.serve); err != nil {
		cli.Close()
		return nil, nil, err
	}
	local, err := cli.PeerAPI.StartLocalPeer(life, name, "", nil, p.local.PeerName, true)
	if err != nil {
		cli.Close()
		return nil, nil, err
	}
	c, _, _, _, err := cli.PeerAPI.PreferExtantRemotePeerGetCircuit(ctx, local, "hermes", "", nil, servicePrefix+id, "", addr, circuitTimeout, nil, true)
	if err != nil {
		cli.Close()
		return nil, nil, err
	}
	return c, cli, nil
}

// retireAbsent stops the links to incarnations that are no longer in the
// roster, even if an idle connection never reports their departure.
func (p *circuitPeer) retireAbsent(members map[string]string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	for id, l := range p.links {
		if members[id] == "" {
			delete(p.links, id)
			l.stop()
		}
	}
}

func (p *circuitPeer) forget(id string, l *peerLink) {
	p.mu.Lock()
	if p.links[id] == l {
		delete(p.links, id)
	}
	p.mu.Unlock()
}

func (p *circuitPeer) readReplies(id string, l *peerLink) {
	c := l.ckt
	defer p.forget(id, l)
	defer l.stop()
	defer l.client.Close()
	defer c.Close(nil)
	for {
		select {
		case f := <-c.Reads:
			if f == nil {
				return
			}
			if f.FromPeerServiceName != servicePrefix+id || f.ToPeerServiceName != p.local.PeerServiceName {
				continue
			}
			l.silentSince.Store(0)
			if ch, ok := l.waiting.LoadAndDelete(f.FragSubject); ok {
				ch.(chan *rpc.Fragment) <- f
			}
		case <-c.Errors:
			return
		case <-c.Halt.ReqStop.Chan:
			return
		case <-l.ctx.Done():
			return
		}
	}
}

func (p *circuitPeer) Send(ctx context.Context, addr string, m Message) error {
	b, err := m.MarshalMsg(nil)
	if err != nil {
		return err
	}
	l, err := p.link(ctx, m.To, addr)
	if err != nil {
		return err
	}
	if err = sendFragment(l.ckt, deliverOp, "", b); err != nil {
		p.forget(m.To, l)
		l.ckt.Close(err)
	}
	return err
}

func (p *circuitPeer) request(ctx context.Context, addr, id string, op int, payload []byte) (*rpc.Fragment, error) {
	l, err := p.link(ctx, id, addr)
	if err != nil {
		return nil, err
	}
	token := rpc.NewCallID("")
	ch := make(chan *rpc.Fragment, 1)
	l.waiting.Store(token, ch)
	defer l.waiting.Delete(token)
	if err := sendFragment(l.ckt, op, token, payload); err != nil {
		p.forget(id, l)
		l.ckt.Close(err)
		return nil, err
	}
	l.silentSince.CompareAndSwap(0, time.Now().UnixNano())
	// A missing remote circuit can silently discard fragments even if the
	// underlying link accepts writes, so a silent link is retired and the
	// next use dials a fresh one. The link also carries INV, ACK and VAL:
	// what retires it is this peer leaving requests unanswered for
	// circuitTimeout, whichever caller notices. One caller's own shorter
	// deadline is not evidence against the peer.
	retire := func(cause error) {
		p.forget(id, l)
		l.ckt.Close(cause)
	}
	silence := time.NewTimer(circuitTimeout)
	defer silence.Stop()
	select {
	case f := <-ch:
		return f, nil
	case <-silence.C:
		retire(context.DeadlineExceeded)
		return nil, context.DeadlineExceeded
	case <-ctx.Done():
		if since := l.silentSince.Load(); since != 0 && time.Since(time.Unix(0, since)) >= circuitTimeout {
			retire(ctx.Err())
		}
		return nil, ctx.Err()
	case <-l.ckt.Halt.ReqStop.Chan:
		p.forget(id, l)
		return nil, errLinkDown
	case <-p.ctx.Done():
		return nil, errLinkDown
	}
}

func (p *circuitPeer) revision(ctx context.Context, addr, id, key string) (uint64, bool) {
	f, err := p.request(ctx, addr, id, revisionOp, []byte(key))
	if err != nil || f.FragOp != revisionOp || len(f.Payload) != 8 {
		return 0, false
	}
	return binary.BigEndian.Uint64(f.Payload), true
}

func (p *circuitPeer) Call(ctx context.Context, addr, id string, q Request, base *uint64) (r Result, done bool, err error) {
	attempt := PeerRequest{Command: q, Revision: base}
	b, err := attempt.MarshalMsg(nil)
	if err != nil {
		return
	}
	f, err := p.request(ctx, addr, id, tryOp, b)
	if err != nil || f.FragOp == pendingOp {
		return
	}
	if f.FragOp == conflictOp {
		return r, false, errConflict
	}
	if f.FragOp == unknownOp {
		return r, false, ErrOutcomeUnknown
	}
	if f.FragOp == rejectOp {
		return r, false, &requestError{string(f.Payload)}
	}
	if f.FragOp != resultOp {
		return r, false, errors.New("unexpected Hermes result fragment")
	}
	_, err = r.UnmarshalMsg(f.Payload)
	return r, err == nil, err
}

// ask is a request of the view-change kind: it waits up to limit for its
// answer, and a slow answer says nothing against the link, which also
// carries the protocol's messages.
func (p *circuitPeer) ask(ctx context.Context, limit time.Duration, addr, id string, op int, payload []byte) ([]byte, error) {
	l, err := p.link(ctx, id, addr)
	if err != nil {
		return nil, err
	}
	token := rpc.NewCallID("")
	ch := make(chan *rpc.Fragment, 1)
	l.waiting.Store(token, ch)
	defer l.waiting.Delete(token)
	if err := sendFragment(l.ckt, op, token, payload); err != nil {
		p.forget(id, l)
		l.ckt.Close(err)
		return nil, err
	}
	wait := time.NewTimer(limit)
	defer wait.Stop()
	select {
	case f := <-ch:
		if f.FragOp != replyOp {
			return nil, ErrUnavailable
		}
		return f.Payload, nil
	case <-wait.C:
		return nil, context.DeadlineExceeded
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-l.ckt.Halt.ReqStop.Chan:
		p.forget(id, l)
		return nil, errLinkDown
	case <-p.ctx.Done():
		return nil, errLinkDown
	}
}

func (p *circuitPeer) report(ctx context.Context, id, addr string, view tube.RMVersionTuple, keys []string) (rep Report, err error) {
	q := ReportRequest{View: view, Keys: keys}
	b, err := q.MarshalMsg(nil)
	if err != nil {
		return
	}
	if b, err = p.ask(ctx, recoveryTimeout, addr, id, reportOp, b); err != nil {
		return
	}
	_, err = rep.UnmarshalMsg(b)
	return
}

// image copies the starting image of view from id, a page at a time.
func (p *circuitPeer) image(ctx context.Context, id, addr string, view tube.RMVersionTuple) (map[string]*KeyState, error) {
	return copyImage(view, func(q ImageRequest) (page ImagePage, err error) {
		b, err := q.MarshalMsg(nil)
		if err != nil {
			return
		}
		if b, err = p.ask(ctx, recoveryTimeout, addr, id, imageOp, b); err != nil {
			return
		}
		_, err = page.UnmarshalMsg(b)
		return
	})
}

func (p *circuitPeer) syncDir(ctx context.Context, id, addr string, view tube.RMVersionTuple, dir string) (int64, error) {
	q := SyncRequest{View: view, Dir: dir}
	b, err := q.MarshalMsg(nil)
	if err != nil {
		return 0, err
	}
	if b, err = p.ask(ctx, storesync.Timeout, addr, id, syncOp, b); err != nil {
		return 0, err
	}
	var done SyncReply
	_, err = done.UnmarshalMsg(b)
	return done.Sent, err
}

// hello tells id that this replica has installed view and reports whether
// id has too.
func (p *circuitPeer) hello(ctx context.Context, id, addr string, view tube.RMVersionTuple) bool {
	b, err := view.MarshalMsg(nil)
	if err != nil {
		return false
	}
	_, err = p.ask(ctx, circuitTimeout, addr, id, helloOp, b)
	return err == nil
}
