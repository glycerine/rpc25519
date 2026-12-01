package zeusdb

import (
	"context"

	"errors"
	"maps"
	"net/url"
	"slices"
	"sync"
	"time"

	rpc "github.com/glycerine/rpc25519"
	"github.com/glycerine/rpc25519/tube"
)

// A member's application peer shares the Tube client's rpc25519 server.
// Naming the service for the Tube incarnation binds both ends even if a
// server address is reused. Each direction reuses its own outbound circuit.
const servicePrefix = "zeusdb-"

const (
	exchangeOp = iota + 1
	reportOp   // what a member holds when a view change reaches it
	imageOp    // one page of the image a view starts from
	replyOp
	unavailableOp
	syncOp // push your store directory to me (dirsync.go)
)
const circuitTimeout = time.Second

// imagePageBytes bounds the record bytes in one page of an image copy, well
// inside what one fragment may carry. A database of any size is copied page
// by page.
const imagePageBytes = 256 << 10

// reportFunc asks the incarnation id at addr what it holds for the change to
// view. imageFunc copies from it the image that view starts from; it answers
// only if it has installed the view.
type reportFunc func(ctx context.Context, id, addr string, view tube.RMVersionTuple) (Report, error)
type imageFunc func(ctx context.Context, id, addr string, view tube.RMVersionTuple) (map[string]*Value, error)

// imageRequest asks for the records after key After, or from the start.
type imageRequest struct {
	View   tube.RMVersionTuple
	After  string
	Resume bool
}

type imagePage struct {
	Rows []*Value
	More bool
}

// imagePages is the key order of one machine's starting image, built when
// the first page is asked for.
type imagePages struct {
	of   *machine
	keys []string
}

// page runs on the event loop. A member serves the image only while it
// holds exactly that: it has installed the view and has accepted and issued
// nothing in it. That lasts until every member has installed, which is as
// long as anyone can need a copy. The records do not change in that time,
// so the pages of one copy are consistent.
func (s *Service) page(q imageRequest) (imagePage, bool) {
	if s.m == nil || s.fatal() != nil || !s.m.roster.View.VersionEqual(&q.View) || !s.m.pristine() {
		return imagePage{}, false
	}
	if s.pages == nil || s.pages.of != s.m {
		s.pages = &imagePages{of: s.m, keys: slices.Sorted(maps.Keys(s.m.keys))}
	}
	keys := s.pages.keys
	from := 0
	if q.Resume {
		from, _ = slices.BinarySearch(keys, q.After)
		if from < len(keys) && keys[from] == q.After {
			from++
		}
	}
	var out imagePage
	size := 0
	for from < len(keys) {
		v := s.m.keys[keys[from]]
		if len(out.Rows) > 0 && size+len(v.Key)+len(v.Val) > imagePageBytes {
			break
		}
		out.Rows = append(out.Rows, v)
		size += len(v.Key) + len(v.Val)
		from++
	}
	out.More = from < len(keys)
	return out, true
}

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
	case reportOp:
		var view tube.RMVersionTuple
		if decode(f.Payload, &view) != nil {
			return false
		}
		if err := s.onLoop(p.ctx, func() {
			if s.observed == nil || !p.member(c, s.observed.Members) {
				return
			}
			if r, ok := s.report(view); ok {
				out = r
			}
		}); err != nil {
			return false
		}
	case imageOp:
		var q imageRequest
		if decode(f.Payload, &q) != nil {
			return false
		}
		if err := s.onLoop(p.ctx, func() {
			if s.m == nil || !p.member(c, s.m.roster.Members) {
				return
			}
			if page, ok := s.page(q); ok {
				out = page
			}
		}); err != nil {
			return false
		}
	case syncOp:
		var q syncRequest
		if decode(f.Payload, &q) != nil {
			return false
		}
		if reply, ok := p.give(c, q); ok {
			out = reply
		}
	default:
		return false
	}
	if out == nil {
		return sendFragment(c, unavailableOp, f.FragSubject, nil) == nil
	}
	b, err := encode(out)
	return err == nil && sendFragment(c, replyOp, f.FragSubject, b) == nil
}

// member reports whether the circuit's far end is one of members.
func (p *circuitPeer) member(c *rpc.Circuit, members map[string]string) bool {
	for id := range members {
		if c.RemoteServiceName == servicePrefix+id {
			return true
		}
	}
	return false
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
func (p *circuitPeer) report(ctx context.Context, id, addr string, view tube.RMVersionTuple) (Report, error) {
	var out Report
	err := p.rpc(ctx, id, addr, reportOp, view, &out)
	return out, err
}

// image copies the starting image of view from id, a page at a time.
func (p *circuitPeer) image(ctx context.Context, id, addr string, view tube.RMVersionTuple) (map[string]*Value, error) {
	return copyImage(view, func(q imageRequest) (page imagePage, err error) {
		err = p.rpc(ctx, id, addr, imageOp, q, &page)
		return
	})
}

// copyImage assembles an image from the pages that fetch returns.
func copyImage(view tube.RMVersionTuple, fetch func(imageRequest) (imagePage, error)) (map[string]*Value, error) {
	keys := map[string]*Value{}
	q := imageRequest{View: view}
	for {
		page, err := fetch(q)
		if err != nil {
			return nil, err
		}
		for _, v := range page.Rows {
			if v == nil || q.Resume && v.Key <= q.After {
				return nil, errors.New("invalid ZeusDB image page")
			}
			keys[v.Key] = v
			q.After, q.Resume = v.Key, true
		}
		if !page.More {
			return keys, nil
		}
		if len(page.Rows) == 0 {
			return nil, errors.New("empty ZeusDB image page")
		}
	}
}
