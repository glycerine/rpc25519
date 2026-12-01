package dbclient

import (
	"bytes"
	"context"
	"encoding/gob"
	"errors"
	"fmt"
	"net/url"
	"strings"
	"sync"
	"time"

	rpc "github.com/glycerine/rpc25519"
)

const (
	part = iota + 1
	end
)
const timeout = 15 * time.Second

// Send one gob per request or reply. Large scans and values span multiple
// fragments on the same ordered circuit.
func send(ctx context.Context, c *rpc.Circuit, v any) error {
	var buf bytes.Buffer
	if err := gob.NewEncoder(&buf).Encode(v); err != nil {
		return err
	}
	for buf.Len() > 0 {
		if err := ctx.Err(); err != nil {
			return err
		}
		f := c.LpbFrom.NewFragment()
		f.Payload = buf.Next(rpc.UserMaxPayload)
		f.FragOp = part
		if buf.Len() == 0 {
			f.FragOp = end
		}
		if _, err := c.SendOneWay(f, time.Second, 0); err != nil {
			return err
		}
	}
	return nil
}
func receive(ctx context.Context, c *rpc.Circuit, v any) error {
	var buf bytes.Buffer
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-c.Halt.ReqStop.Chan:
			return errors.New("database circuit closed")
		case <-c.Errors:
			return errors.New("database circuit error")
		case f := <-c.Reads:
			if f == nil {
				return errors.New("database peer disconnected")
			}
			switch f.FragOp {
			case 0:
				continue // circuit opening
			case part:
				buf.Write(f.Payload)
			case end:
				buf.Write(f.Payload)
				return gob.NewDecoder(&buf).Decode(v)
			default:
				return fmt.Errorf("unexpected database fragment %d", f.FragOp)
			}
		}
	}
}

// Serve registers a client-facing service on the existing database listener.
func Serve(life context.Context, srv *rpc.Server, database string, execute Execute) error {
	return srv.PeerAPI.RegisterPeerServiceFunc(database+"-client", func(local *rpc.LocalPeer, ctx context.Context, incoming <-chan *rpc.Circuit) error {
		ctx, cancel := context.WithCancel(ctx)
		stop := context.AfterFunc(life, cancel)
		var workers sync.WaitGroup
		defer func() { cancel(); stop(); workers.Wait() }()
		for {
			select {
			case <-local.Halt.ReqStop.Chan:
				return nil
			case <-ctx.Done():
				return ctx.Err()
			case c := <-incoming:
				if c == nil {
					return nil
				}
				workers.Add(1)
				go func() {
					defer workers.Done()
					serveCircuit(ctx, c, database, execute)
				}()
			}
		}
	})
}

func serveCircuit(ctx context.Context, c *rpc.Circuit, database string, execute Execute) {
	defer c.Close(nil)
	session, closeSession := context.WithCancel(ctx)
	stop := context.AfterFunc(c.Context, closeSession)
	defer stop()
	defer closeSession()
	for {
		var q Request
		if receive(session, c, &q) != nil {
			return
		}
		var reply Reply
		err := q.Validate(database)
		if err == nil {
			call, cancel := context.WithTimeout(session, timeout)
			reply, err = executeRequest(call, q, execute)
			if err == nil && q.Scan != nil {
				q.Scan.finish(&reply)
			}
			cancel()
		}
		if err != nil {
			if errors.Is(err, context.DeadlineExceeded) && q.mutates() {
				err = fmt.Errorf("%w (a submitted write may have committed)", err)
			}
			reply = Reply{Error: err.Error()}
		}
		if send(session, c, reply) != nil {
			return
		}
	}
}

// A scan has no side effects. Let an in-flight write finish between samples,
// releasing the database lock/event loop on every attempt.
func executeRequest(ctx context.Context, q Request, execute Execute) (Reply, error) {
	for {
		reply, err := execute(ctx, q)
		if q.Scan == nil || !errors.Is(err, ErrScanPending) {
			return reply, err
		}
		select {
		case <-ctx.Done():
			return Reply{}, ctx.Err()
		case <-time.After(50 * time.Millisecond):
		}
	}
}

type Client struct {
	conn    *rpc.Client
	circuit *rpc.Circuit
}

// Dial opens a database circuit without enrolling a data member. The caller
// runs one request at a time and closes the client on leaving the REPL.
func Dial(ctx context.Context, cfg *rpc.Config, database, address string) (*Client, error) {
	if !strings.Contains(address, "://") {
		scheme := "tcp://"
		if cfg.UseQUIC {
			scheme = "udp://"
		}
		address = scheme + address
	}
	u, err := url.Parse(address)
	if err != nil || u.Hostname() == "" || (!cfg.UseSimNet && u.Port() == "") {
		return nil, fmt.Errorf("invalid database address %q", address)
	}
	cfgCopy := cfg.Clone()
	cfgCopy.QuietTestMode = true
	cfgCopy.ClientDialToHostPort = u.Host
	cfgCopy.ConnectTimeout = 5 * time.Second
	name := database + "-shell"
	cli, err := rpc.NewClient(name+"-"+rpc.NewCallID(""), cfgCopy)
	if err != nil {
		return nil, err
	}
	success := false
	defer func() {
		if !success {
			cli.Close()
		}
	}()
	dialCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err = cli.StartWithCtx(dialCtx); err != nil {
		return nil, err
	}
	err = cli.PeerAPI.RegisterPeerServiceFunc(name, func(local *rpc.LocalPeer, peerCtx context.Context, incoming <-chan *rpc.Circuit) error {
		for {
			select {
			case <-peerCtx.Done():
				return nil
			case <-local.Halt.ReqStop.Chan:
				return nil
			case c := <-incoming:
				if c == nil {
					return nil
				}
				c.Close(nil)
			}
		}
	})
	if err != nil {
		return nil, err
	}
	local, err := cli.PeerAPI.StartLocalPeer(ctx, name, "", nil, cli.Name(), true)
	if err != nil {
		return nil, err
	}
	c, _, _, _, err := cli.PeerAPI.PreferExtantRemotePeerGetCircuit(dialCtx, local, name, "", nil, database+"-client", "", u.Scheme+"://"+u.Host, 5*time.Second, nil, true)
	if err != nil {
		return nil, err
	}
	success = true
	return &Client{conn: cli, circuit: c}, nil
}

func (c *Client) Close() { c.conn.Close() }

var ErrDisconnected = errors.New("database connection lost")

func (c *Client) Execute(ctx context.Context, q Request) (Reply, error) {
	call, cancel := context.WithTimeout(ctx, timeout+2*time.Second)
	defer cancel()
	var reply Reply
	err := send(call, c.circuit, q)
	if err == nil {
		err = receive(call, c.circuit, &reply)
	}
	if err == nil && reply.Error == "" {
		err = reply.validate(q)
	}
	if err != nil {
		c.circuit.Close(err)
		if q.mutates() {
			return Reply{}, fmt.Errorf("%w: %w (a submitted write may have committed)", ErrDisconnected, err)
		}
		return Reply{}, fmt.Errorf("%w: %w", ErrDisconnected, err)
	}
	if reply.Error != "" {
		return Reply{}, errors.New(reply.Error)
	}
	return reply, nil
}
