package rpc25519

import (
	"context"
	"fmt"
	"io"
	"net"
	"sync/atomic"
	"testing"
	"time"
)

// A client can be closed while it is still connecting. StartWithCtx does
// that itself when its context is cancelled before the connection is up,
// and a caller that gives up on a client it has just started does the same.
//
// Two things went wrong then. Close read c.conn while the connecting
// goroutine was assigning it, with no lock: a data race on an interface
// value, which this test shows under -race. And on the TCP path a client
// that was closed between dialing and handing its connection over returned
// without closing what it had dialed, so the server kept a connection that
// nobody was at the other end of. The test shows that without -race: every
// connection that the listener accepts must be closed by its client.
func Test095_client_closed_while_connecting_closes_its_connection(t *testing.T) {
	if faketime {
		t.Skip("skip under synctest, net calls will never settle.")
		return
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	panicOn(err)
	defer ln.Close()

	// The listener stands in for a server. It only counts: connections it
	// accepted, and connections whose client closed its end.
	var accepted, closed atomic.Int64
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			accepted.Add(1)
			go func() {
				io.Copy(io.Discard, conn) // returns when the client closes
				conn.Close()
				closed.Add(1)
			}()
		}
	}()

	const clients = 200
	for i := range clients {
		cfg := NewConfig()
		cfg.TCPonly_no_TLS = true
		cfg.QuietTestMode = true
		cfg.ClientDialToHostPort = ln.Addr().String()
		cli, err := NewClient(fmt.Sprintf("test095_%d", i), cfg)
		panicOn(err)
		// Cancelled before the dial can have returned: StartWithCtx closes
		// the client while it connects.
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		if err := cli.StartWithCtx(ctx); err == nil {
			t.Fatalf("client %d started under a cancelled context", i)
		}
	}

	deadline := time.Now().Add(20 * time.Second)
	for accepted.Load() < clients || closed.Load() < accepted.Load() {
		if time.Now().After(deadline) {
			t.Fatalf("of %d clients closed while connecting, the listener accepted %d connections and %d of those were closed by their client",
				clients, accepted.Load(), closed.Load())
		}
		time.Sleep(10 * time.Millisecond)
	}
}
