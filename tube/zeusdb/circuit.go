package zeusdb

import (
	"context"

	"errors"
	"net/url"

	"sync"
	"time"

	rpc "github.com/glycerine/rpc25519"
)

// A member's application peer shares the Tube client's rpc25519 server.
// Naming the service for the Tube incarnation binds both ends even if a
// server address is reused. Each direction reuses its own outbound circuit.
const servicePrefix = "zeusdb-"

const (
	// Older peers used operations 1 through 4 and dropped record timestamps.
	exchangeOp = iota + 5
	snapshotOp
	replyOp
	unavailableOp
	reportOp // a snapshot without the record image
)
const circuitTimeout = time.Second

// A full snapshot is the whole database in one fragment. It gets a budget of
// its own instead of the one second that bounds a protocol exchange.
const snapshotTimeout = 30 * time.Second

// snapshotFunc asks the incarnation id at addr for its sealed image of the
// source view: every record when full, otherwise prefixes and pending slots.
type snapshotFunc func(ctx context.Context, id, addr string, source Roster, full bool) (Snapshot, error)

type circuitPeer struct {
	svc    *Service
	local  *rpc.LocalPeer
	ctx    context.Context
	cancel context.CancelFunc
	mu     sync.Mutex
	links  map[string]*peerLink
}

type peerLink struct {
	ctx     context.Context
	stop    context.CancelFunc
	ready   chan struct{} // closed once the dial has either installed ckt or failed
	ckt     *rpc.Circuit
	client  *rpc.Client
	err     error
	waiting sync.Map // request token -> chan *rpc.Fragment
}

func startCircuitPeer(s *Service) (*circuitPeer, error) {
	node := s.member.TubeClient()
	ctx, cancel := context.WithCancel(node.MyPeer.Ctx)
	p := &circuitPeer{svc: s, ctx: ctx, cancel: cancel, links: make(map[string]*peerLink)}
	service := servicePrefix + s.id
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

func sendFragment(c *rpc.Circuit, op int, token string, payload []byte) error {
	return sendFragmentWithin(c, circuitTimeout, op, token, payload)
}

func sendFragmentWithin(c *rpc.Circuit, limit time.Duration, op int, token string, payload []byte) error {
	f := c.LpbFrom.NewFragment()
	f.FragOp, f.FragSubject, f.Payload = op, token, payload
	_, err := c.SendOneWay(f, limit, 0)
	return err
}

func (p *circuitPeer) link(ctx context.Context, id, addr string) (*peerLink, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if addr == "" || p.ctx.Err() != nil {
		return nil, ErrUnavailable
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
			return nil, ErrUnavailable
		}
	}
	life, stop := context.WithCancel(p.ctx)
	l = &peerLink{ctx: life, stop: stop, ready: make(chan struct{})}
	p.links[id] = l
	p.mu.Unlock()

	dialCtx, endDial := context.WithCancel(ctx)
	endOnRetire := context.AfterFunc(l.ctx, endDial)
	l.ckt, l.client, l.err = p.dial(dialCtx, l.ctx, id, addr)
	endOnRetire()
	endDial()
	if l.err != nil {
		l.stop()
		p.forget(id, l)
	} else {
		go p.readReplies(id, l)
	}
	close(l.ready)
	return l, l.err
}

// Each outgoing circuit owns its physical client. Losing bytes on a
// stream can leave even new circuit handshakes unreadable. Closing this
// client then opens a fresh stream without disturbing Tube's circuits.
func (p *circuitPeer) dial(ctx, life context.Context, id, addr string) (*rpc.Circuit, *rpc.Client, error) {
	endpoint, err := url.Parse(addr)
	if err != nil || endpoint.Host == "" {
		return nil, nil, ErrUnavailable
	}
	node := p.svc.member.TubeClient()
	cfg := *node.Srv.GetConfig()
	cfg.BaseServerName = p.local.BaseServerName
	cfg.BaseServerAddr = node.Srv.LocalNetAddr().String()
	cfg.ClientDialToHostPort = endpoint.Host
	cfg.ConnectTimeout = circuitTimeout
	cli, err := rpc.NewClient("zeusdb-"+rpc.NewCallID("peer"), &cfg)
	if err != nil {
		return nil, nil, err
	}
	if err = cli.StartWithCtx(ctx); err != nil {
		cli.Close()
		return nil, nil, err
	}
	name := servicePrefix + p.svc.id
	if err = cli.PeerAPI.RegisterPeerServiceFunc(name, p.serve); err != nil {
		cli.Close()
		return nil, nil, err
	}
	local, err := cli.PeerAPI.StartLocalPeer(life, name, "", nil, p.local.PeerName, true)
	if err != nil {
		cli.Close()
		return nil, nil, err
	}
	c, _, _, _, err := cli.PeerAPI.PreferExtantRemotePeerGetCircuit(ctx, local, "zeusdb", "", nil, servicePrefix+id, "", addr, circuitTimeout, nil, true)
	if err != nil {
		cli.Close()
		return nil, nil, err
	}
	return c, cli, nil
}

// Stop links to departed incarnations even if an idle connection never
// reports their departure. A recovery request can temporarily redial one.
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

func (p *circuitPeer) request(ctx context.Context, limit time.Duration, addr, id string, op int, payload []byte) (*rpc.Fragment, error) {
	ctx, cancel := context.WithTimeout(ctx, limit)
	defer cancel()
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
	select {
	case f := <-ch:
		return f, nil
	case <-ctx.Done():
		// A missing remote circuit can silently discard fragments even if
		// the underlying link accepts writes. Retry on a fresh circuit.
		if errors.Is(ctx.Err(), context.DeadlineExceeded) {
			p.forget(id, l)
			l.ckt.Close(ctx.Err())
		}
		return nil, ctx.Err()
	case <-l.ckt.Halt.ReqStop.Chan:
		p.forget(id, l)
		return nil, ErrUnavailable
	case <-p.ctx.Done():
		return nil, ErrUnavailable
	}
}

func (p *circuitPeer) receive(c *rpc.Circuit, f *rpc.Fragment) bool {
	if f.FragOp == 0 {
		return true
	}
	s := p.svc
	if f.ToPeerServiceName != servicePrefix+s.id || f.FromPeerServiceName != c.RemoteServiceName {
		return false
	}
	var out any
	limit := circuitTimeout
	switch f.FragOp {
	case exchangeOp:
		var in Packet
		if decode(f.Payload, &in) != nil || c.RemoteServiceName != servicePrefix+in.From || in.To != s.id {
			return false
		}
		if err := s.onLoop(p.ctx, func() {
			if s.leased() && s.m.roster.View.VersionEqual(&in.View) && s.m.roster.Members[in.From] != "" {
				s.m.receive(in)
				if s.leased() {
					out = s.m.packet(in.From)
				}
			}
		}); err != nil {
			return false
		}
	case snapshotOp, reportOp:
		var v Roster
		if decode(f.Payload, &v) != nil {
			return false
		}
		full := f.FragOp == snapshotOp
		if full {
			limit = snapshotTimeout
		}
		if err := s.onLoop(p.ctx, func() {
			if s.observed == nil {
				return
			}
			for id := range s.observed.Members {
				if c.RemoteServiceName == servicePrefix+id {
					if snap, e := s.witness(v, full); e == nil {
						out = snap
					}
					break
				}
			}
		}); err != nil {
			return false
		}
	default:
		return false
	}
	if out == nil {
		return sendFragment(c, unavailableOp, f.FragSubject, nil) == nil
	}
	b, err := encode(out)
	return err == nil && sendFragmentWithin(c, limit, replyOp, f.FragSubject, b) == nil
}
func (p *circuitPeer) rpc(ctx context.Context, id, addr string, op int, in, out any) error {
	return p.rpcWithin(ctx, circuitTimeout, id, addr, op, in, out)
}
func (p *circuitPeer) rpcWithin(ctx context.Context, limit time.Duration, id, addr string, op int, in, out any) error {
	b, err := encode(in)
	if err != nil {
		return err
	}
	f, err := p.request(ctx, limit, addr, id, op, b)
	if err != nil {
		return err
	}
	if f.FragOp != replyOp {
		return ErrUnavailable
	}
	return decode(f.Payload, out)
}
func (p *circuitPeer) snapshot(ctx context.Context, id, addr string, v Roster, full bool) (Snapshot, error) {
	var out Snapshot
	op, limit := reportOp, circuitTimeout
	if full {
		op, limit = snapshotOp, snapshotTimeout
	}
	err := p.rpcWithin(ctx, limit, id, addr, op, v, &out)
	return out, err
}
