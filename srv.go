package rpc25519

// srv.go: simple TCP server, with TLS encryption.

import (
	"bufio"
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/tls"
	"errors"
	"fmt"
	"go/token"
	"io"
	"log"
	"net"
	"net/http"
	"os"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/glycerine/greenpack/msgp"
	"github.com/glycerine/idem"
	"github.com/glycerine/ipaddr"
	"github.com/glycerine/rpc25519/selfcert"
	"github.com/quic-go/quic-go"
	"golang.org/x/net/netutil" // for LimitListener

	//"golang.org/x/time/rate"   // for rate.Limiter
	"github.com/glycerine/rate"
)

var _ = os.MkdirAll
var _ = fmt.Printf

const notClient = false
const yesIsClient = true

//var serverAddress = "0.0.0.0:8443"

//var serverAddress = "192.168.254.151:8443"

var ErrContextCancelled = fmt.Errorf("rpc25519 error: context cancelled")

var ErrContextCancelledPeer = fmt.Errorf("rpc25519 error: context cancelled: LocalPeer.")
var ErrContextCancelledCkt = fmt.Errorf("rpc25519 error: context cancelled: Circuit.")

var ErrHaltRequested = fmt.Errorf("rpc25519 error: halt requested")
var ErrSendTimeout = fmt.Errorf("rpc25519 error: send timeout")

// ErrSendQueueFull is returned by a non-blocking one-way
// send (errWriteDur -1 or > 0 with Config.SendChannelBufferSlots > 0)
// when the connection's send queue is full; the message was not sent.
var ErrSendQueueFull = fmt.Errorf("rpc25519 error: send queue full; message not sent")

// break deadlocks on cli/srv both blocked on sending.
var ErrAntiDeadlockMustQueue = fmt.Errorf("rpc25519 error: must queue send to avoid deadlock. Could not send immediately.")

// boundCh should be buffered, at least 1, if it is not nil. If not nil, we
// will send the bound net.Addr back on it after we have started listening.
func (s *Server) runServerMain(
	serverAddress string, tcp_only bool, certPath string, boundCh chan net.Addr) {

	srvNotInit := s.srvStarted.CompareAndSwap(false, true)
	if !srvNotInit {
		panic("can only start Server once")
	}
	//vv("runServerMain running")

	defer func() {
		//vv("runServerMain defer s.halt=%p", s.halt)
		s.halt.ReqStop.Close()
		s.halt.Done.Close()
	}()
	s.tmStart = time.Now()

	//vv("s.cfg.UseSimNet=%v", s.cfg.UseSimNet)
	if s.cfg.UseSimNet {

		// note this blocks until the server exits.
		s.runSimNetServer(serverAddress, boundCh)
		if !s.cfg.QuietTestMode {
			alwaysPrintf("runSimNetServer exited: %v", s.name)
		}
		return
	}

	log.SetFlags(log.LstdFlags | log.Lshortfile) // Add Lshortfile for short file names

	s.cfg.checkPreSharedKey("server")
	//vv("server: s.cfg.encryptPSK = %v", s.cfg.encryptPSK)

	dirCerts := GetCertsDir()

	sslCA := fixSlash(dirCerts + "/ca.crt") // path to CA cert

	keyName := "node"
	if s.cfg.ServerKeyPairName != "" {
		keyName = s.cfg.ServerKeyPairName
	}

	// since was redundant always,
	// selfcert.LoadNodeTLSConfigProtected() below does not use.
	// So commenting out:
	// path to CA cert to verify client certs, can be same as sslCA
	// sslClientCA := sslCA

	sslCert := fixSlash(fmt.Sprintf(dirCerts+"/%v.crt", keyName))    // path to server cert
	sslCertKey := fixSlash(fmt.Sprintf(dirCerts+"/%v.key", keyName)) // path to server key

	if certPath != "" {
		sslCA = fixSlash(fmt.Sprintf("%v/ca.crt", certPath)) // path to CA cert
		//sslClientCA = sslCA
		sslCert = fixSlash(fmt.Sprintf("%v/%v.crt", certPath, keyName))    // path to server cert
		sslCertKey = fixSlash(fmt.Sprintf("%v/%v.key", certPath, keyName)) // path to server key
	}

	var err error
	var config *tls.Config

	if !tcp_only {
		if s.cfg.UseSimNet {
			panic("cannot have both TLS and UseSimNet true")
		}

		// handle pass-phrase protected certs/node.key
		config, s.creds, err = selfcert.LoadNodeTLSConfigProtected(true, sslCA, sslCert, sslCertKey)
		if err != nil {
			panic(fmt.Sprintf("error on LoadServerTLSConfig(): '%v'", err))
		}
	}

	// Not needed now that we have proper CA cert from gen.sh; or
	// perhaps this is the default anyway(?)
	// In any event, "localhost" is what we see during handshake; but
	// maybe that is because localhost is what we put in the ca.cnf and openssl-san.cnf
	// as the CN and DNS.1 names too(!)
	//config.ServerName = "localhost" // this would be the name of the remote client.

	// start of as http, the get CONNECT and hijack to TCP.

	if tcp_only {
		if s.cfg.UseSimNet {
			panic("cannot have both TCPonly_no_TLS and UseSimNet true")
		}
		// actually just run TCP and not TLS, since we might not have cert authority (e.g. under test)
		s.runTCP(serverAddress, boundCh)
		return
	}

	if s.cfg.SkipVerifyKeys {
		// turns off client cert checking, allowing any
		// random person on the internet to connect... not a good idea!
		config.ClientAuth = tls.NoClientCert
	} else {
		config.ClientAuth = tls.RequireAndVerifyClientCert
	}

	if s.cfg.UseQUIC {
		if s.cfg.TCPonly_no_TLS {
			panic("cannot have both UseQUIC and TCPonly_no_TLS true")
		}
		if s.cfg.UseSimNet {
			panic("cannot have both UseQUIC and UseSimNet true")
		}
		s.runQUICServer(serverAddress, config, boundCh)
		return
	}

	// Listen on the specified serverAddress
	listener, err := tls.Listen("tcp", serverAddress, config)
	if err != nil {
		log.Fatalf("Failed to listen on %v: %v", serverAddress, err)
	}

	// optional: set ListenerLimit to prevent overwhelm if desired.
	// We don't want users to be caught unaware of this limit, so
	// we let them turn it on only if they need it.
	if s.cfg.ListenerLimit > 0 {
		if s.cfg.ListenerLimit < 100 {
			panicf("s.cfg.ListenerLimit must be >= 100 if set, not: %v", s.cfg.ListenerLimit)
		}
		origLsn := listener
		listener = newTlsLimitListener(origLsn, s.cfg.ListenerLimit)
	}

	defer listener.Close()

	addr := listener.Addr()
	//vv("Server listening on %v://%v   ... addr='%#v'/%T", addr.Network(), addr.String(), addr, addr) // net.TCPAddr
	//vv("Server listening on %v://%v", addr.Network(), addr.String())

	switch a := addr.(type) {
	case *net.TCPAddr:
		// a.IP is a net.IP
		if a.IP.IsUnspecified() {
			externalIP, extNetIP := ipaddr.GetExternalIP2() // e.g. 100.x.x.x
			_ = externalIP
			//alwaysPrintf("have unspecified IP, trying to report a specific external: '%v'", externalIP)
			a.IP = extNetIP
		}
	default:
		panic(fmt.Sprintf("arg! handle this type: %T", addr))
	}

	// net.ParseIP() to go from string -> net.IP if need be.
	//scheme, ip, port, isUnspecified, isIPv6, err := ipaddr.ParseURLAddress(hostIP)
	//panicOn(err)
	//vv("server defaults to binding: scheme='%v', ip='%v', port=%v, isUnspecified='%v', isIPv6='%v'", scheme, ip, port, isUnspecified, isIPv6)

	// set s.cfg.BaseServerAddr _before_ sending on boundCh,
	// to avoid races where user ends up not knowing its own Addr.
	s.mut.Lock() // avoid data races
	addrs := addr.Network() + "://" + addr.String()
	s.boundAddressString = addrs
	s.netAddr = addr
	s.cfg.BaseServerAddr = addrs
	//vv("server set s.cfg.BaseServerAddr='%v'", s.cfg.BaseServerAddr)
	AliasRegister(addrs, addrs+" (server: "+s.name+")")
	s.lsn = listener // allow shutdown
	s.mut.Unlock()

	if boundCh != nil {
		timeout_100msec := s.NewTimer(100 * time.Millisecond)
		if timeout_100msec == nil {
			// happens on system shutdown
			return
		}

		select {
		case boundCh <- addr:
		case <-timeout_100msec.C:
		}
		timeout_100msec.Discard()
	}

	for {
		select {
		case <-s.halt.ReqStop.Chan:
			return
		default:
		}

		// Accept a new connection
		conn, err := listener.Accept()
		if err != nil {
			if strings.Contains(err.Error(), "use of closed network connection") {
				// check for shutdown
				select {
				case <-s.halt.ReqStop.Chan:
					return
				default:
				}
			}
			alwaysPrintf("Failed to accept connection: %v", err)
			continue
		}
		//vv("Accepted connection from %v", conn.RemoteAddr())

		// Handle the connection in a new goroutine

		//tlsConn := conn.(*tls.Conn)
		//go s.handleTLSConnection(tlsConn)
		go s.handleTLSConnection(conn)
	}
}

func (s *Server) runTCP(serverAddress string, boundCh chan net.Addr) {

	// Listen on the specified serverAddress
	listener, err := net.Listen("tcp", serverAddress)
	if err != nil {
		log.Fatalf("Failed to listen on %v: %v", serverAddress, err)
	}

	// optional connection limit to prevent overwhelm
	if s.cfg.ListenerLimit > 0 {
		if s.cfg.ListenerLimit < 100 {
			panicf("s.cfg.ListenerLimit must be >= 100 if set, not: %v", s.cfg.ListenerLimit)
		}
		origLsn := listener
		listener = netutil.LimitListener(origLsn, s.cfg.ListenerLimit)
	}
	defer listener.Close()

	addr := listener.Addr()

	s.mut.Lock()
	addrs := addr.Network() + "://" + addr.String()
	s.boundAddressString = addrs
	AliasRegister(addrs, addrs+" (tcp_server: "+s.name+")")
	// set s.lsn under mut to prevent data race.
	s.lsn = listener // allow shutdown
	s.mut.Unlock()

	//vv("Server listening on %v://%v", addr.Network(), addr.String())

	if boundCh != nil {
		timeout_100msec := s.NewTimer(100 * time.Millisecond)
		if timeout_100msec == nil {
			// happens on system shutdown
			return
		}
		select {
		case boundCh <- addr:
		case <-timeout_100msec.C:
		}
		timeout_100msec.Discard()
	}

	if s.cfg.HTTPConnectRequired {
		mux := http.NewServeMux()
		mux.Handle(DefaultRPCPath, s) // calls back to Server.ServeHTTP(),
		httpsrv := &http.Server{Handler: mux}
		httpsrv.Serve(listener) // calls Server.serveConn(conn) with each new connection.
		return
	}

acceptAgain:
	for {
		select {
		case <-s.halt.ReqStop.Chan:
			return
		default:
		}

		// Accept a new connection
		conn, err := listener.Accept()
		if err != nil {
			// If it is a shutdown request, the the s.halt.ReqStop.Chan will return for us.
			if strings.Contains(err.Error(), "use of closed network connection") {
				continue acceptAgain // fullRestart
			}
			alwaysPrintf("Failed to accept connection: %v", err)
			continue acceptAgain
		}
		//vv("server accepted connection from %v", conn.RemoteAddr())

		if false {
			// another rpc system did this:
			if tc, ok := conn.(*net.TCPConn); ok {
				theTCPKeepAlivePeriod := time.Minute * 3
				if theTCPKeepAlivePeriod > 0 {
					tc.SetKeepAlive(true)
					tc.SetKeepAlivePeriod(theTCPKeepAlivePeriod)
					// For *only* 10 seconds, the OS will try to send
					// data even after we close. The default is longer, wethinks.
					tc.SetLinger(10)
				}
			}
		}

		s.serveConn(conn)
	}
}

// can be called after HTTP CONNECT hijack too; see Server.ServeHTTP().
func (s *Server) serveConn(conn net.Conn) {

	//vv("tcp only server: s.cfg.encryptPSK = %v", s.cfg.encryptPSK)
	var randomSymmetricSessKey [32]byte
	var cliEphemPub []byte
	var srvEphemPub []byte
	var cliStaticPub ed25519.PublicKey

	if !s.cfg.TCPonly_no_TLS && s.cfg.encryptPSK {
		var err error
		switch {
		case useVerifiedHandshake:
			randomSymmetricSessKey, cliEphemPub, srvEphemPub, cliStaticPub, err =
				symmetricServerVerifiedHandshake(conn, s.cfg.preSharedKey, s.creds)

		case wantForwardSecrecy:
			randomSymmetricSessKey, cliEphemPub, srvEphemPub, cliStaticPub, err =
				symmetricServerHandshake(conn, s.cfg.preSharedKey, s.creds)

		case mixRandomnessWithPSK:
			randomSymmetricSessKey, err = simpleSymmetricServerHandshake(conn, s.cfg.preSharedKey, s.creds)

		default:
			randomSymmetricSessKey = s.cfg.preSharedKey
		}

		if err != nil {
			alwaysPrintf("tcp/tls failed to athenticate: '%v'", err)
			//continue acceptAgain
			return
		}
	}

	pair := s.newRWPair(conn)
	pair.randomSymmetricSessKeyFromPreSharedKey = randomSymmetricSessKey
	pair.cliEphemPub = cliEphemPub
	pair.srvEphemPub = srvEphemPub
	pair.cliStaticPub = cliStaticPub

	//vv("serveConn(): s.NotifyAllNewClients = %p", s.NotifyAllNewClients)
	select {
	case s.NotifyAllNewClients <- &ConnHalt{Conn: conn, Halt: pair.halt}:
		//vv("sent on NotifyAllNewClients: '%v'", conn.RemoteAddr())
	default:
	}

	go pair.runSendLoop(conn)
	go pair.runReadLoop(conn)
}

func (s *Server) handleTLSConnection(conn net.Conn) {
	//vv("top of handleTLSConnection()")

	// Perform the handshake; it is lazy on first Read/Write, and
	// we want to check the certifcates from the client; we
	// won't get them until the handshake happens. From the docs:
	//
	// Handshake runs the client or server handshake protocol if it has not yet been run.
	//
	// Most uses of this package need not call Handshake explicitly:
	// the first Conn.Read or Conn.Write will call it automatically.
	//
	// For control over canceling or setting a timeout on a handshake,
	// use Conn.HandshakeContext or the Dialer's DialContext method instead.

	// Create a context with a timeout for the handshake, since
	// it can hang.
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	_ = ctx
	defer cancel()

	var tlsConn *tls.Conn
	switch x := conn.(type) {
	case *tls.Conn:
		tlsConn = x
	case *tlsLimitListenerConn:
		tlsConn = x.Conn
	default:
		panicf("unhandled Conn type in handleTLSConnection: %T", conn)
	}

	// ctx gives us a timeout. Otherwise, one must set a deadline
	// on the conn to avoid an infinite hang during handshake.
	if err := tlsConn.HandshakeContext(ctx); err != nil {
		alwaysPrintf("tlsConn.Handshake() failed: '%v'", err)
		conn.Close()
		return
	}

	knownHostsPath := "known_client_keys"
	connState := tlsConn.ConnectionState()
	raddr := tlsConn.RemoteAddr()
	remoteAddr := strings.TrimSpace(raddr.String())

	if !s.cfg.SkipVerifyKeys {
		// NB only ed25519 keys are permitted, any others will result
		// in an immediate error
		good, bad, wasNew, err := hostKeyVerifies(knownHostsPath, &connState, remoteAddr)
		_ = wasNew
		_ = bad
		if err != nil && len(good) == 0 {
			//fmt.Fprintf(os.Stderr, "key failed list:'%#v': '%v'\n", bad, err)
			return
		}
		if err != nil {
			//vv("hostKeyVerifies returned error '%v' for remote addr '%v'", err, remoteAddr)
			return
		}
		const showAcceptedIdentities = false
		if showAcceptedIdentities {
			for i := range good {
				alwaysPrintf("accepted identity for client: '%v' (was new: %v)\n", good[i], wasNew)
			}
		}
	}

	// end of handleTLSConnection()
	s.serveConn(conn)
}

func (s *rwPair) runSendLoop(conn net.Conn) {
	if s.cfg.UseSimNet {
		s.Server.simnode.newGoro("rwPair.runSendLoop")
	}
	stopReason := ""
	_ = stopReason
	defer func() {
		//vv("rwPair(%p) defer of runSendLoop s.SendCh=%p; stopReason='%v'; s.to='%v' s.halt=%p; has len(s.cktServed) = %v ckts", s, s.SendCh, stopReason, s.to, s.halt, len(s.cktServed))
		s.Server.deletePair(s)
		s.halt.ReqStop.Close()
		s.halt.Done.Close()
		s.Server.halt.RemoveChild(s.halt) // undo newRWPair's AddChild (CR-D-87)

		for ckt := range s.cktServed {
			// this should notify the pump too.
			ckt.Halt.ReqStop.CloseWithReason(fmt.Errorf("conn shut: %v", stopReason))
		}
	}()

	sendLoopGoroNum := GoroNumber()
	_ = sendLoopGoroNum
	//vv("srv.go rwPair(%p).runSendLoop(cli '%v' -> '%v' srv) sendLoopGoroNum = [%v] for pairID = '%v'", s, remote(conn), local(conn), sendLoopGoroNum, s.pairID)

	symkey := s.cfg.preSharedKey
	if s.cfg.encryptPSK {
		s.mut.Lock()
		symkey = s.randomSymmetricSessKeyFromPreSharedKey
		s.mut.Unlock()
	}

	//vv("about to make a newBlabber for server send loop; s.Server.cfg = %p", s.Server.cfg)
	w := newBlabber("server send loop", symkey, conn, s.Server.cfg.encryptPSK, maxMessage, true, s.Server.cfg, s, nil)

	// implement ServerSendKeepAlive
	var lastPing time.Time
	var doPing bool
	var pingEvery time.Duration
	var pingWakeTimer *SimTimer
	var pingWakeCh <-chan time.Time
	var keepAliveWriteTimeout time.Duration // := s.cfg.WriteTimeout

	if s.cfg.ServerSendKeepAlive > 0 {
		doPing = true
		pingEvery = s.cfg.ServerSendKeepAlive
		lastPing = time.Now()
		pingWakeTimer = s.Server.NewTimer(pingEvery)
		if pingWakeTimer == nil {
			// shutdown in progress
			stopReason = fmt.Sprintf("pingWakeTimer nil 1")
			return
		}
		//pingWakeTimer.Discard()
		pingWakeCh = pingWakeTimer.C
		// keep the ping attempts to a minimum to keep this loop lively.
		if keepAliveWriteTimeout == 0 || keepAliveWriteTimeout > 10*time.Second {
			keepAliveWriteTimeout = 2 * time.Second
		}
	}

	for {
		if doPing {
			now := time.Now()
			var nextPingDur time.Duration
			if time.Since(lastPing) > pingEvery {
				// transmit the EpochID as the StreamPart in keepalives.
				s.keepAliveMsg.HDR.StreamPart = atomic.LoadInt64(&s.epochV.EpochID)
				err := w.sendMessage(conn, &s.keepAliveMsg, &keepAliveWriteTimeout)
				//vv("srv sent rpc25519 keep alive. err='%v'; keepAliveWriteTimeout='%v'", err, keepAliveWriteTimeout)
				if err != nil {
					alwaysPrintf("server had problem sending keep alive: '%v'", err)
					if errors.Is(err, ErrPartialFrameWritten) {
						// the stream now holds a partial frame.
						stopReason = fmt.Sprintf("rwPair send loop keepalive: %v", err)
						conn.Close()
						return
					}
				} else {
					s.lastPingSentTmu.Store(now.UnixNano())
				}
				lastPing = now
				nextPingDur = pingEvery
			} else {
				nextPingDur = lastPing.Add(pingEvery).Sub(now)
			}
			pingWakeTimer.Discard()
			pingWakeTimer = s.Server.NewTimer(nextPingDur)
			if pingWakeTimer == nil {
				// shutdown in progress
				stopReason = fmt.Sprintf("pingWakeTimer nil 2")
				return
			}
			pingWakeCh = pingWakeTimer.C
		}

		//vv("%v server runSendLoop about to wait on s.SendCh = %p ; local(conn)='%v'; remote(conn)='%v'", s.Server.name, s.SendCh, local(conn), remote(conn))
		select {
		case <-pingWakeCh:
			// check and send above.
			continue

		case ckt := <-s.cktServedAdd:
			s.cktServed[ckt] = true
			//vv("cktServedAdd added ckt from '%v'. len now = %v", ckt.RpbTo.NetAddr, len(s.cktServed))
		case ckt := <-s.cktServedDel:
			delete(s.cktServed, ckt)
			//vv("cktServedAdd deleted ckt from '%v'. len now = %v", ckt.RpbTo.NetAddr, len(s.cktServed))
		case <-s.closePairIfNoCircuits:
			nCkt := len(s.cktServed)
			//vv("rwPair.runSendLoop: closePairIfNoCircuits; len circuits = %v", nCkt)
			if nCkt == 0 {
				//vv("rwPair.runSendLoop: fin closePairIfNoCircuits; no ckts.")
				stopReason = fmt.Sprintf("rwPair.closePairIfNoCircuits: no circuits")
				return
			}

		case msg := <-s.SendCh:
			//vv("srv %v (%v) sendLoop got from s.SendCh=%p, sending msg.HDR = '%v'", s.Server.name, s.from, s.SendCh, msg.HDR.String())

			real, ok := s.Server.unNAT.Get(msg.HDR.To)
			if ok && real != msg.HDR.To {
				//vv("unNAT replacing msg.HDR.To '%v' -> '%v'", msg.HDR.To, real)
				msg.HDR.To = real
			}

			//err := w.sendMessage(conn, msg, &s.cfg.WriteTimeout)
			err := w.sendMessage(conn, msg, nil)
			if err != nil {
				// notify any short-time-waiting server push user.
				// This is super useful to let goq retry jobs quickly.
				msg.LocalErr = err
				if msg.DoneCh != nil {
					msg.DoneCh.Close()
				}
				if errors.Is(err, ErrPartialFrameWritten) {
					// Specular Bug 8: a deadline cut this frame
					// short; the stream is unusable.
					stopReason = fmt.Sprintf("rwPair send loop: %v", err)
					conn.Close()
					return
				}
				// can become very noisy on shutdown, comment out.
				//alwaysPrintf("sendMessage got err = '%v'; on trying to send Seqno=%v", err, msg.HDR.Seqno)
				// just let user try again?
			} else {
				// tell caller there was no error.
				if msg.DoneCh != nil {
					msg.DoneCh.Close()
				}
				lastPing = time.Now() // no need for ping
			}
		case <-s.halt.ReqStop.Chan:
			stopReason = fmt.Sprintf("rwPair s.halt.ReqStop.Chan, s.halt=%p", s.halt)
			return
		}
	}
}

func (s *rwPair) runReadLoop(conn net.Conn) {
	if s.cfg.UseSimNet {
		s.Server.simnode.newGoro("rwPair.runReadLoop")
		//vv("runReadLoop for server '%v'; from '%v' to '%v'", s.Server.name, s.from, s.to)
	}
	//if s.Server.cfg.UseSimNet {}
	stopReason := ""
	_ = stopReason
	ctx, canc := context.WithCancel(context.Background())
	//vv("rpc25519.Server: run-Read-loop starting! local conn = '%v'; remote='%v'; s.halt=%p", conn.LocalAddr(), remote(conn), s.halt)
	defer func() {
		// A peer's bytes must not be able to abort the whole server
		// process; drop just this connection instead (CR-D-83).
		if r := recover(); r != nil {
			alwaysPrintf("rpc25519.Server: runReadLoop recovered from panic '%v'; closing connection from '%v'", r, remote(conn))
		}
		//vv("rpc25519.Server: runReadLoop shutting down for local conn = '%v'; remote='%v'; s.halt=%p; stopReason='%v'", conn.LocalAddr(), remote(conn), s.halt, stopReason)
		canc()
		s.Server.numRWPair.Add(-1)
		s.halt.ReqStop.Close()
		s.halt.Done.Close()
		conn.Close() // just the one, let other clients continue.
	}()

	localAddr := local(conn)
	remoteAddr := remote(conn)

	symkey := s.cfg.preSharedKey
	if s.cfg.encryptPSK {
		s.mut.Lock()
		symkey = s.randomSymmetricSessKeyFromPreSharedKey
		s.mut.Unlock()
	}

	//vv("about to make a newBlabber for server read loop; s.Server.cfg = %p", s.Server.cfg)
	w := newBlabber("server read loop", symkey, conn, s.Server.cfg.encryptPSK, maxMessage, true, s.Server.cfg, s, nil)

	for {
		select {
		case <-s.halt.ReqStop.Chan:
			//vv("s.halt.ReqStop.Chan requested!")
			stopReason = fmt.Sprintf("s.halt.ReqStop.Chan requested s.halt=%p", s.halt)
			return
		default:
		}

		// It does not work to use a timeout with readMessage.
		// Under load, we will get
		// partial reads which are then difficult to
		// recover from, because we have not tracked
		// how much of the rest of the incoming
		// stream needs to be discarded!
		// So: always read without a timeout. Update:
		// we've eliminated the readTimeout parameter all together
		// to disallow it.
		req, err := w.readMessage(conn)
		if err == io.EOF {
			if !s.Server.cfg.QuietTestMode {
				// pretty frequent due to utilities connecting for
				// a moment. so for now we will quit this disconnect
				// report.
				//alwaysPrintf("server sees io.EOF from receiveMessage on conn '%v' -> '%v'", local(conn), remote(conn))
			}
			// close of socket before read of full message.
			// shutdown this connection or we'll just
			// spin here at 500% cpu.
			stopReason = fmt.Sprintf("err==io.EOF s.halt=%p", s.halt)
			return
		}
		if err != nil {
			//vv("srv read loop err = '%v'", err)
			r := err.Error()
			if strings.Contains(r, "remote error: tls: bad certificate") {
				//vv("ignoring client connection with bad TLS cert.")
				continue
			}
			if strings.Contains(r, "i/o timeout") || strings.Contains(r, "deadline exceeded") {
				//if strings.Contains(r, "deadline exceeded") {
				// just our readTimeout happening, so we can poll on shutting down, above.
				continue
			}
			if strings.Contains(r, "use of closed network connection") {
				stopReason = fmt.Sprintf("use of closed network connection s.halt=%p", s.halt)
				return // shutting down
			}

			// "timeout: no recent network activity" should only
			// be seen on disconnection of a client because we
			// have a 10 second heartbeat going.
			if strings.Contains(r, "timeout: no recent network activity") {
				// We should never see this because of our app level keep-alives.
				// If we do, then it means the client really went down.
				//vv("quic server read loop exiting on '%v'", err)
				stopReason = fmt.Sprintf("timeout: no recent network s.halt=%p", s.halt)
				return
			}
			if strings.Contains(r, "Application error 0x0 (remote)") {
				// normal message from active client who knew they were
				// closing down and politely let us know too. Otherwise
				// we just have to time out.
				stopReason = fmt.Sprintf("Application error 0x0 s.halt=%p", s.halt)
				return
			}

			if !s.Server.cfg.QuietTestMode {
				alwaysPrintf("ugh. error from remote %v: %v", conn.RemoteAddr(), err)
			}
			stopReason = fmt.Sprintf("some other error s.halt=%p ; err='%v'", s.halt, err)
			return
		}
		if req == nil {
			// simnet shutdown can cause this
			stopReason = fmt.Sprintf("req=nil s.halt=%p", s.halt)
			continue
		}

		// Apply rate limit, if configured.
		if s.rateLimiter != nil {
			if err := s.rateLimiter.Wait(s.halt.ReqStop.Chan, ctx); err != nil {
				// ctx has been cancelled (or over deadline).
				return
			}
		}

		//vv("srv read loop sees req = '%v'", req.String())

		//if s.debugFirstReadMsg == nil {
		//	s.debugFirstReadMsg = req
		//}

		if req.HDR.From != "" {
			s.Server.unNAT.Set(req.HDR.From, remoteAddr)
		}
		if req.HDR.To != "" {
			s.Server.unNAT.Set(req.HDR.To, localAddr)
		}

		switch req.HDR.Typ {

		case CallKeepAlive:
			//vv("srv read loop got an rpc25519 keep alive.")
			s.lastPingReceivedTmu.Store(time.Now().UnixNano())
			continue

		case CallPeerStart, CallPeerStartCircuit, CallPeerStartCircuitTakeToID,
			CallPeerStartCircuitAtMostOne:

			// Why this is not in its own goroutine? Backpressure.
			// It is important to provide back pressure
			// and let the sends catch up with the reads... we
			// just need to make sure that the sends don't also
			// depend on a read happening, since then we can deadlock.
			// To wit: peerbackPump in pump.go now detects a
			// busy send loop and queues closes to avoid such
			// deadlocks. See also the comments on
			// SendOneWayMessage in srv.go.

			// LoopComm generalizes the s.SendCh to include
			// the read-loop channels that users also
			// need in order that ckt can be closed
			// when their net.Conn socket goes down. We _were_ leaking
			// user (tube) circuit handling goroutines then.

			err := s.Server.PeerAPI.bootstrapCircuit(notClient, req, ctx, s.loopy)
			//err := s.Server.PeerAPI.bootstrapCircuit(notClient, req, ctx, s.SendCh)
			if err != nil {
				// only error is on shutdown request received.
				stopReason = fmt.Sprintf("bootstrapCircuit error s.halt=%p err='%v'", s.halt, err)
				return
			}
			continue
		case CallPeerCircuitEstablishedAck:
			err := s.Server.PeerAPI.gotCircuitEstablishedAck(notClient, req, ctx, s.loopy)
			if err != nil {
				// only error is on shutdown request received.
				stopReason = fmt.Sprintf("gotCircuitEstablishedAck error s.halt=%p err='%v'", s.halt, err)
				return
			}
			continue
		}
		if s.Server.notifies.handleReply_to_CallID_ToPeerID(notClient, ctx, req) {
			//vv("server side (%v) notifies says we are done after "+
			//	"req = '%v'", s.from, req.HDR.String())
			continue
		} else {
			//vv("server side (%v) notifies says we are NOT done after "+
			//	"req = '%v'", s.from, req.HDR.String())
		}

		if req.HDR.Typ == CallPeerTraffic ||
			req.HDR.Typ == CallPeerTrafficWithServiceFallback ||
			req.HDR.Typ == CallPeerError {
			// on shutdown we can get here. Don't freak.
			// But! regular traffic too? seeing AE here
			// after leader restarts as follower...
			// just regular CallPeerTraffic ! why
			// did not the notifies above get it?
			//
			// Specular Bug 9: that is a frame for a circuit or
			// local peer we do not have, typically one of a
			// restarted peer's old incarnation, routed here by
			// address. Drop it; do not tear down this healthy
			// connection (and every circuit on it).
			select {
			case <-s.halt.ReqStop.Chan:
				stopReason = fmt.Sprintf("CallPeerTraffic|CallPeerError|CallPeerTrafficWithServiceFallback during shutdown s.halt=%p ; req='%v'", s.halt, req)
				return
			default:
			}
			continue
		}

		// Idea: send the job to the central work queue, so
		// we service jobs fairly in FIFO order.
		// Update: turns out this didn't really matter.
		// So we got rid of the work queue.
		job := &job{req: req, conn: conn, pair: s, w: w}

		s.handleIncomingMessage(ctx, req, job)
	}
}

func (pair *rwPair) handleIncomingMessage(ctx context.Context, req *Message, job *job) {

	switch req.HDR.Typ {

	// We destroy the FIFO of a stream if we don't
	// queue up the stream messages here, exactly in
	// the order we received them.
	case CallUploadBegin, CallRequestBistreaming:
		// early but sequential setup, we'll revist
		// this again for CallUploadBegin to add ctx and
		// cancel func. The important thing is that
		// we queue up req in the stream channel now.
		pair.Server.registerInFlightCallToCancel(req, nil, nil)

		// fallthrough and processWork to handle the rest;
		// we just needed to do this beforehand to make sure
		// we got FIFO order of incoming Messages.
		// Once we start a goroutine for processWork,
		// FIFO order will be lost.

	case CallUploadMore, CallUploadEnd:
		pair.Server.handleUploadParts(req)
		return
	}

	// Workers requesting jobs can keep calls open for
	// minutes or hours or days; so we cannot just have
	// just use this readLoop goroutine to process
	// call sequentially; we cannot block here: this
	// has to be in a new goroutine.
	go pair.Server.processWork(job)
}

// Client and Server both use (their own copies) to keep code in sync.
// In fact they might even share one, if in the same process.
type notifies struct {
	// use mapIDtoChan instead of mutex in notifies, to avoid
	// deadlocks with the cli readLoop and the peer pump both accessing,
	// while the cli readLoop wants the pump to service the
	// channel send it got from the notifies map in the first place;
	// while the pump wants to unregister a shutdown peerID chan.

	notifyOnReadCallIDMap  *mapIDtoChan
	notifyOnErrorCallIDMap *mapIDtoChan

	notifyOnReadToPeerIDMap  *mapIDtoChan
	notifyOnErrorToPeerIDMap *mapIDtoChan

	notifyOnReadToExtantPeerServiceName  *mapIDtoChan
	notifyOnErrorToExtantPeerServiceName *mapIDtoChan

	u UniversalCliSrv
}

// for notifies to avoid long holds of a mutex, we use this instead.
// See also mutmap.go, a later generic version.
type mapIDtoChan struct {
	mut sync.RWMutex
	m   map[string]chan *Message
}

func newMapIDtoChan() *mapIDtoChan {
	return &mapIDtoChan{
		m: make(map[string]chan *Message),
	}
}
func (m *mapIDtoChan) get(id string) (ch chan *Message, ok bool) {
	m.mut.RLock()
	ch, ok = m.m[id]
	m.mut.RUnlock()
	return
}
func (m *mapIDtoChan) set(id string, ch chan *Message) {
	m.mut.Lock()
	m.m[id] = ch
	m.mut.Unlock()
}
func (m *mapIDtoChan) del(id string) {
	m.mut.Lock()
	delete(m.m, id)
	m.mut.Unlock()
}
func (m *mapIDtoChan) clear() {
	m.mut.Lock()
	clear(m.m)
	m.mut.Unlock()
}
func (m *mapIDtoChan) keys() (ks []string) {
	m.mut.Lock()
	for k := range m.m {
		ks = append(ks, k)
	}
	m.mut.Unlock()
	return
}

func newNotifies(isCli bool, u UniversalCliSrv) *notifies {
	return &notifies{
		u:                      u,
		notifyOnReadCallIDMap:  newMapIDtoChan(),
		notifyOnErrorCallIDMap: newMapIDtoChan(),

		notifyOnReadToPeerIDMap:  newMapIDtoChan(),
		notifyOnErrorToPeerIDMap: newMapIDtoChan(),

		notifyOnReadToExtantPeerServiceName:  newMapIDtoChan(),
		notifyOnErrorToExtantPeerServiceName: newMapIDtoChan(),

		//isCli:                    isCli,
	}
}

// For Peer/Object systems, ToPeerID get priority over CallID
// to allow such systems to implement custom message
// types. An example is the Fragment/Peer/Circuit system.
func (c *notifies) handleReply_to_CallID_ToPeerID(isCli bool, ctx context.Context, msg *Message) (done bool) {

	//vv("handleReply_to_CallID_ToPeerID(isCli=%v) msg='%v'", isCli, msg)
	switch msg.HDR.Typ {
	case CallError, CallPeerError:
		// not CallPeerFromIsShutdown, since the pump is handling it on ReadsIn

		//alwaysPrintf("error type seen!: '%v'", msg.HDR.Typ.String())

		// give ToPeerID priority
		if msg.HDR.ToPeerID != "" {

			wantsErrObj, ok := c.notifyOnErrorToPeerIDMap.get(msg.HDR.ToPeerID)
			//vv("ok = %v on c.notifyOnErrorToPeerIDMap.get(msg.HDR.ToPeerID='%v')", ok, msg.HDR.ToPeerID)
			if ok {
				select {
				case wantsErrObj <- msg:
					//vv("notified a channel! %p for ToPeerID '%v'; was sent msg='%v'", wantsErrObj, msg.HDR.ToPeerID, msg)

				case <-ctx.Done():
					// think we want backpressure and to make sure the peer goro keep up.
				case <-c.u.GetHostHalter().ReqStop.Chan:
					// ctx not enough for clean shutdown, need this too.

				}
				return true // only send to ToPeerID, not CallID too.
			}
		}

		wantsErr, ok := c.notifyOnErrorCallIDMap.get(msg.HDR.CallID)
		//vv("ok = %v on c.notifyOnErrorToCallIDMap.get(msg.HDR.CallID='%v')", ok, msg.HDR.CallID)
		if ok {
			select {
			case wantsErr <- msg:
			//vv("notified a channel! %p for CallID '%v'", wantsErr, msg.HDR.CallID)
			case <-ctx.Done():
			case <-c.u.GetHostHalter().ReqStop.Chan:
				// ctx not enough for clean shutdown, need this too.
			}
			return true
		}
	} // end CallError

	if msg.HDR.ToPeerID != "" {

		wantsToPeerID, ok := c.notifyOnReadToPeerIDMap.get(msg.HDR.ToPeerID)
		//vv("have ToPeerID msg = '%v'; ok='%v'; for '%v'", msg.HDR.String(), ok, msg.HDR.ToPeerID)
		if ok {
			// two attempts, 1 sec + 4 sec, instead of 5 sec,
			// so we can warn alound about possible deadlock.

			select {
			case wantsToPeerID <- msg:
				//vv("sent msg to wantsToPeerID=%p ; msg='%v'", wantsToPeerID, msg.HDR.String())
				return true // only send to ToPeerID, priority over CallID.
			case <-ctx.Done():
				return
			case <-c.u.GetHostHalter().ReqStop.Chan: // ctx not enough
				return
			case <-time.After(time.Second):
				vv("warning: notifies sees difficult send/maybe hang: (wantsToPeerID=%p) have ToPeerID msg = '%v'; for '%v'", wantsToPeerID, msg.HDR.String(), msg.HDR.ToPeerID)
				//vv("1st all stacks = \n %v \n", allstacks())
				//vv("end allstacks dump")
			}

			select {
			case wantsToPeerID <- msg:
				//vv("sent msg to wantsToPeerID=%p ; msg='%v'", wantsToPeerID, msg.HDR.String())
			case <-ctx.Done():
				return
			case <-c.u.GetHostHalter().ReqStop.Chan: // ctx not enough
				return
			case <-time.After(4 * time.Second):
				alwaysPrintf("deadlock prevention kicked in. dropping msg='%v'", msg)
			}
			return true // only send to ToPeerID, priority over CallID.
		} else {
			//vv("debug: no key for msg with msg.HDR.ToPeerID='%v', c.notifyOnReadToPeerIDMap.keys='%#v'", msg.HDR.ToPeerID, c.notifyOnReadToPeerIDMap.keys())
		}
	}

	wantsCallID, ok := c.notifyOnReadCallIDMap.get(msg.HDR.CallID)
	//vv("isCli=%v, c.notifyOnReadCallIDMap[callID='%v'] -> %p, ok=%v", c.isCli, msg.HDR.CallID, wantsCallID, ok)
	if ok {
		select {
		case wantsCallID <- msg:
			//vv("isCli = %v; notifies.handleReply notified registered channel for callID = '%v'", isCli, msg.HDR.CallID)
		case <-ctx.Done():
		case <-c.u.GetHostHalter().ReqStop.Chan: // ctx not enough
		}
		return true
	}
	return false
}

type job struct {
	req  *Message
	conn net.Conn
	pair *rwPair
	w    *blabber
}

// PRE: only req.HDR.Typ in {CallUploadMore, CallUploadEnd}
// should be calling here.
func (s *Server) handleUploadParts(req *Message) {

	callID := req.HDR.CallID

	s.inflight.mut.Lock()
	cc, ok := s.inflight.activeCalls[callID]
	var part int64
	_ = part
	if ok {
		// track progress
		part = req.HDR.StreamPart
		cc.lastStreamPart = part
	}
	s.inflight.mut.Unlock()

	if !ok {
		alwaysPrintf("Warning: dropping a StreamPart: '%s' because no handler "+
			"registered/inflight. This is highly un-expected. "+
			"However, it might mean the server func exited with "+
			"an error but the client has not caught up with "+
			"that yet. hdr='%v'", req.HDR.Typ, req.HDR.String())
		return
	}

	// be aware that we are on the read-loop goroutine stack here.
	// If we are stalled, we will stall all reads on the server.
	// If we hang, the server becomes unresponsive.
	//
	// BUT! This is probably good, because we *want* back-pressure
	// when under load. If the streamer cannot take any more
	// messages, then we don't want to read any more off the wire either.
	// Just wait until a slot opens up.

	select {
	case cc.streamCh <- req:
		//vv("handleUploadParts: cc.StreamCh: sent req with part %v", part)
	case <-s.halt.ReqStop.Chan:
		return

		// don't time out here! allow for back-pressure on
		// the network read, which can be transmitted across
		// TCP to slow the sending side down.
	}
}

func (s *Server) processWork(job *job) {

	var callme1 OneWayFunc
	var callme2 TwoWayFunc
	var callmeServerSendsDownloadFunc ServerSendsDownloadFunc
	var callmeUploadReaderFunc UploadReaderFunc

	var callmeBi BistreamFunc

	foundCallback1 := false
	foundCallback2 := false
	foundServerSendsDownload := false
	foundBistream := false
	foundUploader := false

	req := job.req
	//vv("processWork got job: req.HDR='%v'", req.HDR.String()) // not see 040 hang

	if req.HDR.Typ == CallCancelPrevious {
		s.cancelCallID(req.HDR.CallID)
		return
	}

	//vv("processWork() sees req.HDR = %v", req.HDR.String())

	conn := job.conn
	pair := job.pair
	w := job.w

	req.HDR.Nc = conn

	if req.HDR.Typ == CallNetRPC {
		//vv("have IsNetRPC call: '%v'", req.HDR.ToServiceName)
		err := pair.callBridgeNetRpc(req, job)
		if err != nil {
			alwaysPrintf("callBridgeNetRpc errored out: '%v'", err)
		}
		return // continue
	}

	switch req.HDR.Typ {
	case CallRPC:
		back, ok := s.callme2map.Get(req.HDR.ToServiceName)
		if ok {
			callme2 = back
			foundCallback2 = true
		} else {
			s.respondToReqWithError(req, job, fmt.Sprintf("error! CallRPC begin received but no server side upcall registered for req.HDR.ServiceName='%v'; req.HDR.CallID='%v'", req.HDR.ToServiceName, req.HDR.CallID))
			return
		}
	case CallRequestBistreaming:
		back, ok := s.callmeBistreamMap.Get(req.HDR.ToServiceName)
		if ok {
			callmeBi = back
			foundBistream = true
			//vv("foundBistream true!")
		} else {
			s.respondToReqWithError(req, job, fmt.Sprintf("error! CallRequestBistreaming received but no server side upcall registered for req.HDR.ToServiceName='%v'; req.HDR.CallID='%v'", req.HDR.ToServiceName, req.HDR.CallID))
			return
		}
	case CallRequestDownload:
		back, ok := s.callmeServerSendsDownloadMap.Get(req.HDR.ToServiceName)
		if ok {
			callmeServerSendsDownloadFunc = back
			foundServerSendsDownload = true
		} else {
			s.respondToReqWithError(req, job, fmt.Sprintf("error! CallRequestDownload received but no server side upcall registered for req.HDR.ToServiceName='%v'; req.HDR.CallID='%v'", req.HDR.ToServiceName, req.HDR.CallID))
			return
		}
	case CallUploadBegin:
		uploader, ok := s.callmeUploadReaderMap.Get(req.HDR.ToServiceName)
		if !ok {
			// nothing to do
			// send back a CallError
			s.respondToReqWithError(req, job, fmt.Sprintf("error! CallUploadBegin stream begin received but no registered stream upload reader available on the server. req.HDR.ToServiceName='%v'; req.HDR.CallID='%v'", req.HDR.ToServiceName, req.HDR.CallID))
			return
		}
		foundUploader = true
		callmeUploadReaderFunc = uploader

	case CallUploadMore, CallUploadEnd:
		panic("cannot see these here, must for FIFO of the stream be called from the readloop")

	case CallOneWay:
		back, ok := s.callme1map.Get(req.HDR.ToServiceName)
		if ok {
			callme1 = back
			foundCallback1 = true
		} else {
			s.respondToReqWithError(req, job, fmt.Sprintf("error! CallOneWay received but no server side callme1map upcall registered for HDR.ToServiceName='%v'; from req.HDR='%v'", req.HDR.ToServiceName, req.HDR.String()))
			return
		}
	}

	if !foundCallback1 &&
		!foundCallback2 &&
		!foundServerSendsDownload &&
		!foundBistream &&
		!foundUploader {
		//vv("warning! no callbacks found for req = '%v'", req)
		return
	}

	if foundCallback1 {
		callme1(req)
		return
	}

	// handle:
	//
	// foundCallback2
	// foundServerSendsDownload
	// foundBistream
	// foundUploader

	//vv("foundCallback2 true, req.HDR = '%v'", req.HDR)

	//vv("req.Nc local = '%v', remote = '%v'", local(req.Nc), remote(req.Nc))
	//vv("stream local = '%v', remote = '%v'", local(stream), remote(stream))
	//vv("conn   local = '%v', remote = '%v'", local(conn), remote(conn))

	reply := s.GetEmptyMessage()

	// enforce these are the same.
	replySeqno := req.HDR.Seqno
	reqCallID := req.HDR.CallID
	serviceName := req.HDR.ToServiceName
	//serviceNameVersion := req.HDR.ToPeerServiceNameVersion

	// allow user to change Subject
	reply.HDR.Subject = req.HDR.Subject

	// allow cancellation of inflight calls.
	ctx0 := context.Background()
	var cancelFunc context.CancelFunc
	var deadline time.Time
	if !req.HDR.Deadline.IsZero() {
		//vv("server side sees deadline set on request HDR: '%v'", req.HDR.Deadline)
		deadline = req.HDR.Deadline
		ctx0, cancelFunc = context.WithDeadline(ctx0, deadline)
	} else {
		//vv("server side sees NO deadline")
		ctx0, cancelFunc = context.WithCancel(ctx0)
	}
	defer cancelFunc()
	ctx := ContextWithHDR(ctx0, &req.HDR)
	s.registerInFlightCallToCancel(req, cancelFunc, ctx)

	defer s.noLongerInFlight(reqCallID)
	req.HDR.Ctx = ctx

	var err error
	switch {
	case foundCallback2:
		err = callme2(req, reply)
		//err = callme2(ctx, req, reply) // add ctx?
	case foundServerSendsDownload:
		help := s.newServerSendDownloadHelper(ctx, job)
		err = callmeServerSendsDownloadFunc(s, ctx, req, help.sendDownloadPart, reply)
	case foundBistream:
		help := s.newServerSendDownloadHelper(ctx, job)
		err = callmeBi(s, ctx, req, req.HDR.streamCh, help.sendDownloadPart, reply)
	case foundUploader:
		err = pair.beginReadStream(ctx, callmeUploadReaderFunc, req, reply)
	}
	if err != nil {
		reply.JobErrs = err.Error()
	}
	// don't read from req now, just in case callme2 messed with it.

	reply.HDR.Created = time.Now()
	reply.HDR.Serial = issueSerial()
	reply.HDR.From = pair.from
	reply.HDR.To = pair.to

	// We are able to match call and response rigorously on the CallID, or Seqno, alone.
	reply.HDR.CallID = reqCallID
	reply.HDR.Seqno = replySeqno
	reply.HDR.Typ = CallRPCReply
	reply.HDR.Deadline = deadline
	reply.HDR.ToServiceName = serviceName
	//reply.HDR.ToPeerServiceNameVersion = serviceNameVersion
	reply.HDR.FromServiceName = serviceName
	//reply.HDR.FromPeerServiceNameVersion = serviceNameVersion

	//vv("2way about to send its reply: '%#v'", reply)

	// We write ourselves rather than switch
	// goroutines. We've added a mutex
	// inside sendMessage so our writes won't conflict
	// with keep-alive pings.
	//err = w.sendMessage(conn, reply, &s.cfg.WriteTimeout)
	err = w.sendMessage(conn, reply, nil)
	if err != nil {
		alwaysPrintf("sendMessage got err = '%v'; on trying to send Seqno=%v", err, reply.HDR.Seqno)

		// should we be tearing down the pair?
	}

	// NB: server side reply.DoneCh is not used.
	s.FreeMessage(reply)
}

// Servers read and respond to requests. Two APIs are available.
//
// Using the rpc25519.Message based API:
//
//	Register1Func() and Register2Func() register callbacks.
//
// Using the net/rpc API:
//
//	Server.Register() registers structs with callback methods on them.
//
// The net/rpc API is implemented as a layer on top of the rpc25519.Message
// based API. Both can be used concurrently if desired.
type Server struct {
	// holdsSharedQUIC: this server holds one reference on
	// cfg.shared, released once by Close (CR-D-86).
	holdsSharedQUIC bool

	mut sync.Mutex

	//StartSimNet   chan *SimNetConfig
	simnet     *Simnet
	simnode    *simnode
	simNetAddr *SimNetAddr
	srvStarted atomic.Bool

	boundAddressString string
	netAddr            net.Addr

	cfg        *Config
	quicConfig *quic.Config
	tmStart    time.Time

	lastPairID atomic.Int64

	jobcount int64

	name  string // which server, for debugging.
	creds *selfcert.Creds

	callme2map *Mutexmap[string, TwoWayFunc]
	callme1map *Mutexmap[string, OneWayFunc]

	// client -> server streams
	callmeUploadReaderMap *Mutexmap[string, UploadReaderFunc]

	// server -> client streams
	callmeServerSendsDownloadMap *Mutexmap[string, ServerSendsDownloadFunc]
	callmeBistreamMap            *Mutexmap[string, BistreamFunc]

	notifies *notifies
	PeerAPI  *peerAPI // must be Exported to users!

	fragLock sync.Mutex

	lsn  io.Closer // net.Listener
	halt *idem.Halter

	remote2pair *Mutexmap[string, *rwPair]

	// autoCliDialGate serializes auto-client dials per destination.
	autoCliDialGate sync.Map // destination -> chan struct{} with capacity 1
	pair2remote     *Mutexmap[*rwPair, string]

	// let fast orphan circuits find their slow/lazy created rwPair
	cktWantsPair *Mutexmap[string, *Circuit]

	// also need to be able to un-nat things!
	// to translate from the msg.HDR.From to what
	// the net.Conn actually thinks--when not on
	// a hole-punching network like Tailscale.
	unNAT *Mutexmap[string, string]

	// RemoteConnectedCh sends the remote host:port address
	// when the server gets a new client,
	// See srv_test.go Test004_server_push for example,
	// where it is used to avoid a race/panic.
	RemoteConnectedCh chan *ServerClient

	// NotifyAllNewClients sends the halter for conn's
	// rwpair, so that users can notice when a client drops.
	// It allows monitoring of the close-down, as well
	// as start up (RemoteConnectedCh only notifies on start-up).
	// This is optional of course; it can be nil.
	// NotifyAllNewClients should be a buffered channel,
	// since the server will default: out quickly if
	// it cannot be sent on.
	NotifyAllNewClients chan *ConnHalt

	// net/rpc implementation details
	serviceMap sync.Map   // map[string]*service
	reqLock    sync.Mutex // protects freeReq
	freeReq    *Request
	respLock   sync.Mutex // protects freeResp
	freeResp   *Response

	msgLock sync.Mutex // protects freeMsg
	freeMsg *Message

	// try to avoid expensive sync.Map.Load call
	// for the common case of just one service.
	svcCount atomic.Int64
	svc0     *service
	svc0name string

	// We put cancellation support on the
	// server rather than the rwPair in case
	// the pair gets torn down during a
	// reconnect. We still want to support
	// cancellation after a reconnect.
	inflight inflight

	// protect with mut to avoid data races.
	autoClients []*Client

	numRWPair atomic.Int64
}

// linear search for now. frequently fastest for small count anyway.

func (s *Server) deleteFromAutoCli(c *Client) {
	s.halt.RemoveChild(c.halt) // the auto-client is gone (CR-D-87)
	s.mut.Lock()
	defer s.mut.Unlock()
	for i, cli := range s.autoClients {
		if cli == c {
			s.autoClients = append(s.autoClients[:i], s.autoClients[(i+1):]...)
			return
		}
	}
}

type ServerClient struct {
	Remote string
	GoneCh chan struct{}
}

func newServerClient(remote string) *ServerClient {
	return &ServerClient{
		Remote: remote,
		GoneCh: make(chan struct{}),
	}
}

// layer2 will provide a 2nd, symmetric encryption
// layer for post-quantum resistance like Wireguard.
type layer2 struct {
	preSharedKey  []byte // must be 32 bytes, else we will panic.
	sessionSecret bytes.Buffer
	// symKey will be our 2nd layer of symmetric encryption key.
	// It is the SHA-256 HMAC of sessionSecret using key preSharedKey.
	symkey []byte
}

func (l *layer2) setup() {
	if len(l.preSharedKey) != 32 {
		panic("preSharedKey must be 32 bytes long")
	}
	sec := l.sessionSecret.Bytes()
	if len(sec) < 100 {
		panic("session key too short")
	}
	l.symkey = computeHMAC(sec, l.preSharedKey)

	// clear out the sessionSecret
	for i := range sec {
		sec[i] = 0
	}
	l.sessionSecret = bytes.Buffer{}
}

func (server *Server) getRequest() *Request {
	server.reqLock.Lock()
	req := server.freeReq
	if req == nil {
		req = new(Request)
	} else {
		server.freeReq = req.next
		*req = Request{}
	}
	server.reqLock.Unlock()
	return req
}

func (server *Server) freeRequest(req *Request) {
	server.reqLock.Lock()
	req.next = server.freeReq
	server.freeReq = req
	server.reqLock.Unlock()
}

func (server *Server) getResponse() *Response {
	server.respLock.Lock()
	resp := server.freeResp
	if resp == nil {
		resp = new(Response)
	} else {
		server.freeResp = resp.next
		*resp = Response{}
	}
	server.respLock.Unlock()
	return resp
}

func (server *Server) freeResponse(resp *Response) {
	server.respLock.Lock()
	resp.next = server.freeResp
	server.freeResp = resp
	server.respLock.Unlock()
}

func (s *Server) GetEmptyMessage() *Message {
	s.msgLock.Lock()
	msg := s.freeMsg
	if msg == nil {
		msg = new(Message)
	} else {
		s.freeMsg = msg.nextOrReply
		*msg = Message{}
	}
	s.msgLock.Unlock()
	return msg
}

func (s *Server) FreeMessage(msg *Message) {
	s.msgLock.Lock()
	msg.nextOrReply = s.freeMsg
	s.freeMsg = msg
	s.msgLock.Unlock()
}

// like net_server.go NetServer.ServeCodec
func (p *rwPair) callBridgeNetRpc(reqMsg *Message, job *job) error {
	//vv("bridge called! subject: '%v'", reqMsg.HDR.ToServiceName)

	// defer func() {
	// 	r := recover()
	// 	vv("bridge returning... subject: '%v'; r='%v'", reqMsg.HDR.ToServiceName, r)
	// 	if r != nil {
	// 		alwaysPrintf("callBridgeNetRpc recovered a panic: '%v'", r)
	// 		panic(r)
	// 	}
	// }()

	p.encBuf.Reset()
	p.encBufWriter.Reset(&p.encBuf)
	p.greenCodec.enc.Reset(p.encBufWriter)

	p.decBuf.Reset()
	p.decBuf.Write(reqMsg.JobSerz)
	p.greenCodec.dec.Reset(&p.decBuf)

	service, mtype, req, argv, replyv, keepReading, wantsCtx, err := p.readRequest(p.greenCodec)
	//vv("p.readRequest() back with err = '%v'; req='%#v'", err, req)
	if err != nil {
		if debugLog && err != io.EOF {
			log.Println("rpc:", err)
		}
		if !keepReading {
			return err
		}
		// send a response if we actually managed to read a header.
		if req != nil {
			p.sendResponse(reqMsg, req, invalidRequest, p.greenCodec, err.Error(), job)
			p.Server.freeRequest(req)
		}
		return err
	}
	//vv("about to callMethodByReflection")
	service.callMethodByReflection(p, reqMsg, mtype, req, argv, replyv, p.greenCodec, wantsCtx, job)

	return nil
}

func (s *service) callMethodByReflection(pair *rwPair, reqMsg *Message, mtype *methodType, req *Request, argv, replyv reflect.Value, codec ServerCodec, wantsCtx bool, job *job) {

	mtype.Lock()
	mtype.numCalls++
	mtype.Unlock()
	function := mtype.method.Func

	// Invoke the method, providing a new value for the reply.
	var returnValues []reflect.Value
	if wantsCtx {
		//vv("wantsCtx so setting up to cancel...")
		ctx0 := context.Background()
		var cancelFunc context.CancelFunc
		if !reqMsg.HDR.Deadline.IsZero() {
			ctx0, cancelFunc = context.WithDeadline(ctx0, reqMsg.HDR.Deadline)
		} else {
			ctx0, cancelFunc = context.WithCancel(ctx0)
		}
		defer cancelFunc()
		ctx := ContextWithHDR(ctx0, &reqMsg.HDR)

		pair.Server.registerInFlightCallToCancel(reqMsg, cancelFunc, ctx)
		defer pair.Server.noLongerInFlight(reqMsg.HDR.CallID)

		reqMsg.HDR.Ctx = ctx

		rctx := reflect.ValueOf(ctx)
		// vv("about to ctx function.Call()...")
		// defer func() {
		// 	r := recover()
		// 	vv("ctx function.Call defer running... has r= '%v'", r)
		// 	if r != nil {
		// 		panic(r)
		// 	}
		// }()
		returnValues = function.Call([]reflect.Value{s.rcvr, rctx, argv, replyv})
		//vv("back from ctx function.Call()...")

	} else {
		returnValues = function.Call([]reflect.Value{s.rcvr, argv, replyv})
	}
	//vv("back from function.Call()...")
	// The return value for the method is an error.
	errInter := returnValues[0].Interface()
	errmsg := ""
	if errInter != nil {
		errmsg = errInter.(error).Error()
	}

	greenReplyv, ok := replyv.Interface().(Green)
	if !ok {
		panic(fmt.Sprintf("reply must be Green. type '%T' was not.", replyv.Interface()))
	}
	//vv("about to pair.sendResponse")
	pair.sendResponse(reqMsg, req, greenReplyv, codec, errmsg, job)
	//vv("past pair.sendResponse; errmsg='%v'; greenReplyv = '%v'", errmsg, greenReplyv)
	pair.Server.freeRequest(req)
}

// called by callMethodByReflection
func (p *rwPair) sendResponse(reqMsg *Message, req *Request, reply Green, codec ServerCodec, errmsg string, job *job) {

	//vv("pair sendResponse() top, reply: '%#v'", reply)

	resp := p.Server.getResponse()
	// Encode the response header
	resp.ServiceMethod = req.ServiceMethod
	if errmsg != "" {
		resp.Error = errmsg
		reply = invalidRequest
	}
	resp.Seq = req.Seq
	//vv("srv sendResonse() for req.Seq = %v; resp='%#v'", req.Seq, resp)
	p.sending.Lock()
	err := codec.WriteResponse(resp, reply)
	if err != nil {
		alwaysPrintf("error writing resp was '%v'; resp='%#v'", err, resp)
	}
	if debugLog && err != nil {
		log.Println("rpc: writing response:", err)
	}
	p.sending.Unlock()
	p.Server.freeResponse(resp)

	msg := p.Server.GetEmptyMessage()
	msg.HDR.Created = time.Now()
	msg.HDR.Serial = issueSerial()
	msg.HDR.From = job.pair.from
	msg.HDR.To = job.pair.to

	msg.HDR.ToServiceName = reqMsg.HDR.FromServiceName
	msg.HDR.ToPeerServiceNameVersion = reqMsg.HDR.FromPeerServiceNameVersion
	msg.HDR.FromServiceName = reqMsg.HDR.ToServiceName
	msg.HDR.FromPeerServiceNameVersion = reqMsg.HDR.ToPeerServiceNameVersion

	msg.HDR.Subject = reqMsg.HDR.Subject // echo back
	msg.HDR.Typ = CallRPCReply
	msg.HDR.Seqno = reqMsg.HDR.Seqno       // echo back
	msg.HDR.CallID = reqMsg.HDR.CallID     // echo back
	msg.HDR.Deadline = reqMsg.HDR.Deadline // echo back
	// We are able to match call and response rigourously on the CallID alone.

	by := p.encBuf.Bytes()
	msg.JobSerz = make([]byte, len(by))
	copy(msg.JobSerz, by)
	//vv("response JobSerz is len %v; blake3= '%v'", len(by), blake3OfBytesString(by))
	//err = job.w.sendMessage(p.Conn, msg, &p.cfg.WriteTimeout)
	err = job.w.sendMessage(p.Conn, msg, nil)
	if err != nil {
		alwaysPrintf("sendMessage got err = '%v'; on trying to send Seqno=%v", err, msg.HDR.Seqno)
		// just let user try again?
	} else {
		//vv("srv sendMessage went ok")
	}
	p.Server.FreeMessage(msg)
}

// from net/rpc Server.readRequest
func (p *rwPair) readRequest(codec ServerCodec) (service *service, mtype *methodType, req *Request, argv, replyv reflect.Value, keepReading bool, wantsCtx bool, err error) {
	//vv("pair readRequest() top")

	service, mtype, req, keepReading, wantsCtx, err = p.readRequestHeader(codec)
	// err can legit be: rpc: can't find method Arith.BadOperation
	// if a method is not found, so do not panic on err here.
	if err != nil {
		if !keepReading {
			return
		}
		// discard body
		codec.ReadRequestBody(nil)
		//vv("srv readRequest got err='%v' back: req='%#v'", err, req)
		return
	}
	//vv("srv readRequest got back: req='%#v'", req)

	// Decode the argument value.
	argIsValue := false // if true, need to indirect before calling.
	if mtype.ArgType.Kind() == reflect.Pointer {
		argv = reflect.New(mtype.ArgType.Elem())
	} else {
		argv = reflect.New(mtype.ArgType)
		argIsValue = true
	}
	// argv guaranteed to be a pointer now.

	//vv("argv is '%#v'", argv)
	greenArgv, ok := argv.Interface().(Green)
	if !ok {
		panic(fmt.Sprintf("argv must be Green. type '%T' was not.", argv.Interface()))
	}

	if err = codec.ReadRequestBody(greenArgv); err != nil {
		return
	}
	if argIsValue {
		argv = argv.Elem()
	}

	replyv = reflect.New(mtype.ReplyType.Elem())

	switch mtype.ReplyType.Elem().Kind() {
	case reflect.Map:
		replyv.Elem().Set(reflect.MakeMap(mtype.ReplyType.Elem()))
	case reflect.Slice:
		replyv.Elem().Set(reflect.MakeSlice(mtype.ReplyType.Elem(), 0, 0))
	}
	return
}

func (p *rwPair) readRequestHeader(codec ServerCodec) (svc *service, mtype *methodType, req *Request, keepReading bool, wantsCtx bool, err error) {
	// Grab the request header.
	req = p.Server.getRequest()
	err = codec.ReadRequestHeader(req)
	if err != nil {
		req = nil
		if err == io.EOF || err == io.ErrUnexpectedEOF {
			return
		}
		err = errors.New("rpc: server cannot decode request: " + err.Error())
		return
	}

	// We read the header successfully. If we see an error now,
	// we can still recover and move on to the next request.
	keepReading = true

	dot := strings.LastIndex(req.ServiceMethod, ".")
	if dot < 0 {
		err = errors.New("rpc: service/method request ill-formed: " + req.ServiceMethod)
		return
	}
	serviceName := req.ServiceMethod[:dot]
	methodName := req.ServiceMethod[dot+1:]

	// Look up the request.
	var svci any
	var ok bool

	// sync.Map serviceMap.Load() is costly, try to
	// optimize it away when we only have one service.
	if p.Server.svcCount.Load() == 1 {
		if serviceName != p.Server.svc0name {
			err = errors.New("rpc: can't find service " + req.ServiceMethod)
			return
		} else {
			svc = p.Server.svc0
		}
	} else {
		svci, ok = p.Server.serviceMap.Load(serviceName)
		if !ok {
			err = errors.New("rpc: can't find service " + req.ServiceMethod)
			return
		}
		svc = svci.(*service)
	}
	mtype = svc.method[methodName]
	if mtype == nil {
		mtype = svc.ctxMethod[methodName]
		if mtype == nil {
			err = errors.New("rpc: can't find method " + req.ServiceMethod)
		} else {
			wantsCtx = true
		}
	}
	return
}

// Register implements the net/rpc Server.Register() API. Its docs:
//
// Register publishes in the server the set of methods of the
// receiver value that satisfy the following conditions:
//   - exported method of exported type
//   - two arguments, both of exported type
//   - the second argument is a pointer
//   - one return value, of type error
//
// It returns an error if the receiver is not an exported type or has
// no suitable methods. It also logs the error using package log.
// The client accesses each method using a string of the form "Type.Method",
// where Type is the receiver's concrete type.
//
// rpc25519 addendum:
//
// Callback methods in the `net/rpc` style traditionally look like this first
// `NoContext` example below. We now allow a context.Context as an additional first
// parameter. The ctx will a pointer to the `rpc25519.HDR` header from the
// incoming Message set on it. Call rpc25519.HDRFromContext()
// to retreive it.
//
//	func (s *Service) NoContext(args *Args, reply *Reply) error
//
// * new:
//
//	func (s *Service) GetsContext(ctx context.Context, args *Args, reply *Reply) error {
//	  if hdr, ok := rpc25519.HDRFromContext(ctx); ok {
//	        fmt.Printf("GetsContext called with HDR = '%v'; "+
//	             "HDR.Nc.RemoteAddr() gives '%v'; HDR.Nc.LocalAddr() gives '%v'\n",
//	             h.String(), h.Nc.RemoteAddr(), h.Nc.LocalAddr())
//	   } else {
//	        fmt.Println("HDR not found")
//	   }
//	}
func (s *Server) Register(rcvr msgp.Encodable) error {
	return s.register(rcvr, "", false)
}

// RegisterName is like [Register] but uses the provided name for the type
// instead of the receiver's concrete type.
func (s *Server) RegisterName(name string, rcvr msgp.Encodable) error {
	return s.register(rcvr, name, true)
}
func (s *Server) register(rcvr msgp.Encodable, name string, useName bool) error {

	svc := new(service)
	svc.typ = reflect.TypeOf(rcvr)
	svc.rcvr = reflect.ValueOf(rcvr)
	sname := name
	if !useName {
		sname = reflect.Indirect(svc.rcvr).Type().Name()
	}
	if sname == "" {
		s := "rpc.Register: no service name for type " + svc.typ.String()
		log.Print(s)
		return errors.New(s)
	}
	if !useName && !token.IsExported(sname) {
		s := "rpc.Register: type " + sname + " is not exported"
		log.Print(s)
		return errors.New(s)
	}
	svc.name = sname

	// Install the methods
	svc.method = suitableMethods(svc.typ, logRegisterError)

	svc.ctxMethod = contextFirstSuitableMethods(svc.typ, logRegisterError)

	if len(svc.method) == 0 && len(svc.ctxMethod) == 0 {
		str := ""

		// To help the user, see if a pointer receiver would work.
		method := suitableMethods(reflect.PointerTo(svc.typ), false)
		ctxMethod := contextFirstSuitableMethods(reflect.PointerTo(svc.typ), false)

		if len(method) != 0 || len(ctxMethod) != 0 {
			str = "rpc.Register: type " + sname + " has no exported methods of suitable type (hint: pass a pointer to value of that type)"
		} else {
			str = "rpc.Register: type " + sname + " has no exported methods of suitable type"
		}
		log.Print(str)
		return errors.New(str)
	}

	if _, dup := s.serviceMap.LoadOrStore(sname, svc); dup {
		return errors.New("rpc: service already defined: " + sname)
	}

	count := s.svcCount.Add(1)
	if count == 1 {
		s.svc0 = svc
		s.svc0name = sname
	}

	return nil
}

type ConnHalt struct {
	Conn net.Conn
	Halt *idem.Halter
}

// keep the pair of goroutines running
// the read loop and the write loop
// for a given connection together so
// we can figure out who to SendCh to
// and how to halt each other.
type rwPair struct {
	pairID int64 // for metrics, looking at fairness/starvation

	// our parent Server
	Server *Server

	// copy of Server.cfg for convenience
	cfg *Config

	Conn   net.Conn
	SendCh chan *Message

	halt *idem.Halter

	// net/rpc api
	greenCodec   *greenpackServerCodec
	sending      sync.Mutex
	encBuf       bytes.Buffer // target for codec writes: encode into here first
	encBufWriter *bufio.Writer
	decBuf       bytes.Buffer // target for code reads.

	// creds:

	// mut protects the following
	mut sync.Mutex

	// the ephemeral keys from the ephemeral ECDH handshake
	// to estblish randomSymmetricSessKeyFromPreSharedKey
	randomSymmetricSessKeyFromPreSharedKey [32]byte
	cliEphemPub                            []byte
	srvEphemPub                            []byte
	// only one of these two will be filled here, depending on if we are client or server.
	srvStaticPub ed25519.PublicKey
	cliStaticPub ed25519.PublicKey

	// cache instead of compute on every call
	from string
	to   string

	// better here than on cfg, more likely to work.
	lastReadMagic7 atomic.Int64

	// grid based server's auto-client?
	isAutoCli bool

	lastPingReceivedTmu atomic.Int64
	lastPingSentTmu     atomic.Int64

	// rwPair gets its own keep alive message
	// to avoid data races with any client(s) also here,
	// and will transmit epochV.EpochID in any
	// keep-alive ping.
	epochV       EpochVers
	keepAliveMsg Message

	// track ckt being served so when our socket conn
	// goes down we can tell the users of the ckt that it is gone.
	cktServedAdd          chan *Circuit
	cktServedDel          chan *Circuit
	cktServed             map[*Circuit]bool
	closePairIfNoCircuits chan struct{} // deliberate close of net.Conn not in use.

	// loopy is a proxy for communicating with the send and read loops
	// from circuit bootstrap and close down points. loopy
	// helps generalize over Client and Server, enabling users
	// to inject new *Circuit and ckt.Close() notification into
	// the appropriate read and send loops.
	loopy *LoopComm

	// for debugging only, if needed.
	// off generally to avoid leaking the first message per circuit.
	//debugFirstReadMsg *Message

	rateLimiter *rate.Limiter
}

func (s *Server) newRWPair(conn net.Conn) *rwPair {

	p := &rwPair{
		pairID: s.lastPairID.Add(1),
		cfg:    s.cfg.Clone(),
		Server: s,
		Conn:   conn,
		// unbuffered by default; see Config.SendChannelBufferSlots.
		SendCh: make(chan *Message, max(0, s.cfg.SendChannelBufferSlots)),
		from:   local(conn),
		to:     remote(conn),
		epochV: EpochVers{EpochTieBreaker: NewCallID("")},

		// runSendLoop handles these.
		cktServedAdd:          make(chan *Circuit, 100),
		cktServedDel:          make(chan *Circuit, 100),
		cktServed:             make(map[*Circuit]bool),
		closePairIfNoCircuits: make(chan struct{}, 100),
	}
	p.loopy = &LoopComm{
		sendCh:                p.SendCh,
		cktServedAdd:          p.cktServedAdd,
		cktServedDel:          p.cktServedDel,
		closePairIfNoCircuits: p.closePairIfNoCircuits,
	}
	if s.cfg.RateLimitEveryDur > 0 {
		hz := rate.Every(s.cfg.RateLimitEveryDur)
		burst := int(hz)
		p.rateLimiter = rate.NewLimiter(hz, burst)
	}

	p.halt = idem.NewHalterNamed(fmt.Sprintf("Server.rwPair(%p)", p))
	p.loopy.sendLoopGone = p.halt.ReqStop.Chan
	s.halt.AddChild(p.halt)
	p.keepAliveMsg.HDR.Typ = CallKeepAlive
	p.keepAliveMsg.HDR.Subject = p.epochV.EpochTieBreaker

	p.encBufWriter = bufio.NewWriter(&p.encBuf)
	p.greenCodec = &greenpackServerCodec{
		pair:         p,
		rwc:          nil,
		dec:          msgp.NewReader(&p.decBuf),
		enc:          msgp.NewWriter(p.encBufWriter),
		encBufWriter: p.encBufWriter,
		encBufItself: &p.encBuf,
	}

	key := remote(conn) // or p.to

	s.numRWPair.Add(1)
	s.mut.Lock() // want these two set together atomically.
	s.remote2pair.Set(key, p)
	s.pair2remote.Set(p, key)
	s.mut.Unlock()
	//vv("made new rwPair=%p, with sendCh=%p for local(conn)='%v' -> remote(conn)='%v'", p, p.SendCh, p.from, p.to)

	var addMeCkt *Circuit
	s.cktWantsPair.Update(func(m map[string]*Circuit) {
		ckt, ok := m[key]
		if ok {
			addMeCkt = ckt
			ckt.setLoopyIfUnset(p.loopy)
			delete(m, key)
			//vv("not-great repaired: just set ckt.loopy for late made rwPair: cktID= '%v'", ckt.CircuitID)
		}
	})
	gcCktWants(s.cktWantsPair)
	if addMeCkt != nil {
		// just made freshly buffered above, so cannot block.
		p.loopy.cktServedAdd <- addMeCkt
	}

	sc := newServerClient(key)
	//p.allDone = sc.GoneCh
	select {
	case s.RemoteConnectedCh <- sc:
	default:
	}
	return p
}

// registerAutoCliCleanup hands the auto-client's send loop the
// hook that removes its routing entries when it dies. It
// reports false if the client or server is already stopping.
func (s *Server) registerAutoCliCleanup(cli *Client, key string, p *rwPair) bool {
	gcMe := &autoCliInRwPair{
		srv:  s,
		key:  key,
		pair: p,
	}
	select {
	case cli.garbageCollectThisRwPairCh <- gcMe:
		return true
	case <-cli.halt.ReqStop.Chan:
		// cli send loop is gone, so
		// cli.garbageCollectThisRwPairCh will never be serviced.
	case <-s.halt.ReqStop.Chan:
	}
	// prevent hangs on shutdown
	p.halt.ReqStop.Close()
	p.halt.Done.Close()
	// and leave no tombstone route: a later send must find no
	// connection, and so dial again (CR-D-42).
	s.deletePair(p)
	s.deleteFromAutoCli(cli)
	return false
}

func (s *Server) deletePair(p *rwPair) {
	s.mut.Lock() // hung here trying to shutdown a simnet server, 403 membership test
	defer s.mut.Unlock()

	key, ok := s.pair2remote.Get(p)
	if !ok {
		return
	}
	//vv("deleting pair: key='%v'; rwPair p.from = '%v'; isAutoCli=%v; caller=%v", key, p.from, p.isAutoCli, fileLine(2))
	s.pair2remote.Del(p)
	// compare-and-delete: a duplicate connection to the same
	// address must not remove the live one's route (CR-D-42).
	if cur, ok := s.remote2pair.Get(key); ok && cur == p {
		s.remote2pair.Del(key)
	}
}

var ErrNetConnectionNotFound = fmt.Errorf("error in SendMessage: net.Conn not found")
var ErrWrongCallTypeForSendMessage = fmt.Errorf("error in SendMessage: msg.HDR.Typ must be CallOneWay or CallUploadBegin; or greater in number")

// SendMessage can be used on the server to push data to
// one of the connected clients.
//
// The Message msg should have msg.JobSerz set, as well as
// the HDR fields Subject, CallID, and Seqno.
// The NewCallID() can be used to generate a random (without
// conflicts with prior CallID if needed/not matching
// a previous call.
//
// If the HDR.To destination address is not already connected to the server, the
// ErrNetConnectionNotFound error will be returned.
//
// errWriteDur is how long we pause waiting for the
// writing goroutine to send the message or give us a fast
// error reply. Early discovery of client disconnect
// can allow us to try other (worker) clients, rather
// than wait for pings or other slow error paths.
//
// The errWriteDur can be set to a few seconds if this would
// save the caller a minute of two of waiting to discover
// the send is unlikely to suceed; or to time.Duration(0) if
// they want no pause after writing Message to the connection.
// The default if errWriteDur < 0 is 30 msec. It is a guess and aims at balance:
// allowing enough time to get an error back from quic-go
// if we are going to discover "Application error 0x0 (remote)"
// right away, and not wanting to stall the caller too much.
//
// goq uses this srv.SendMessage(), cli.OneWaySend(),
// cli.SendAndGetReply(), cli.GetReadIncomingCh(),
// cli.LocalAddr(), and cli.Close(). It calls here
// with errWriteDur = 5 seconds.
func (s *Server) SendMessage(callID, subject, destAddr string, data []byte, seqno uint64,
	errWriteDur time.Duration) error {

	pair, ok := s.remote2pair.Get(destAddr)

	if !ok {
		alwaysPrintf("could not find destAddr='%v' in our map: '%#v'", destAddr, s.remote2pair)
		return ErrNetConnectionNotFound
	}
	//vv("found remote2pair for destAddr = '%v': '%#v'", destAddr, pair)

	msg := NewMessage()
	msg.JobSerz = data

	from := local(pair.Conn)
	to := remote(pair.Conn)
	subject = fmt.Sprintf("srv.SendMessage('%v')", subject)

	mid := NewHDR(from, to, subject, CallOneWay, 0)
	if callID != "" {
		mid.CallID = callID
	}
	mid.Seqno = seqno
	msg.HDR = *mid

	//vv("send message attempting to send %v bytes to '%v'", len(data), destAddr)
	select {
	case pair.SendCh <- msg:
		//vv("sent to pair.SendCh, msg='%v'", msg.HDR.String())

		//    case <-s.TimeAfter(time.Second):
		//vv("warning: time out trying to send on pair.SendCh")
	case <-s.halt.ReqStop.Chan:
		// shutting down
		return ErrShutdown()
	}

	var dur time.Duration

	if errWriteDur < 0 {
		dur = 30 * time.Millisecond
	} else if errWriteDur > 0 {
		dur = errWriteDur
	}

	if dur > 0 {
		//vv("srv SendMessage about to wait %v to check on connection.", dur)

		sendTimeout := s.NewTimer(dur)
		if sendTimeout == nil {
			// shutdown in progress
			return ErrShutdown()
		}
		defer sendTimeout.Discard()
		sendTimeoutCh := sendTimeout.C

		select {
		case <-msg.DoneCh.WhenClosed():
			//vv("srv SendMessage got back msg.LocalErr = '%v'", msg.LocalErr)
			return msg.LocalErr
		case <-sendTimeoutCh:
			//vv("srv SendMessage timeout after waiting %v", dur)
			return ErrSendTimeout
		case <-s.halt.ReqStop.Chan:
			// shutting down
			return ErrShutdown()
		}
	}
	return nil
}

// destAddrToSendCh needs to unNAT to make destAddr
// when behind Network-Address-Translation boxes.
// Callers should re-write the msg.HDR.To if the
// returned to is different from destAddr, to avoid
// having to have the sendLoop do it again.
func (s *Server) destAddrToSendCh(destAddr string) (sendCh *LoopComm, haltCh chan struct{}, to, from string, ok bool) {

	var pair *rwPair
	pair, ok = s.remote2pair.Get(destAddr)
	if !ok {
		real, ok2 := s.unNAT.Get(destAddr)
		if ok2 && real != destAddr {
			//vv("unNAT replacing destAddr '%v' -> '%v'", destAddr, real)
			destAddr = real
			// and try again
			pair, ok = s.remote2pair.Get(destAddr)
		} else {
			//vv("tried to unNAT but !(ok2 == %v) || (real(%v) == destAddr(%v)",
			//   ok2, real, destAddr)
		}
	} else {
		//vv("no unNAT needed, found destAddr = '%v' in remote2pair", destAddr)
	}

	if !ok {
		// do we know it by its base server name?
		destAddr1, destServerBaseName := autoCliToBaseURL(destAddr)

		if destAddr1 != destAddr {
			pair, ok = s.remote2pair.Get(destAddr1)
		}
		// is this inducing multiple same-named auto-cli? nope; not the problem
		if !ok {
			// Also needed to prevent making 2x auto-cli.
			// Original motivation:
			// remedy: srv.go:1985 yikes! Server did not find destAddr (auto-cli on) server='srv_node_1'; destAddr='simnet://srv_node_0' in remote2pair: '[simnet://auto-cli-from-srv_node_0-to-srv_node_1 simnet://srv_node_2]'

			// Example: if on server 'node_1' and trying
			// to reach dest 'node_0', construct remote dest as
			// 'simnet://auto-cli-from-srv_node_0-to-srv_node_1'
			// to see if we can use the remote-client-initiated socket.
			localNetAddr := s.LocalNetAddr()
			localhost := localNetAddr.String()
			// notice that because we are looking at the
			// remote name, it is reversed... althought actually
			// we should check both b/c we don't care either way.
			pair, ok = s.findAutoCliPair(localNetAddr.Network(), localhost, destServerBaseName)
			//vv("synth='%v' -> ok=%v; destAddr='%v' destServerBaseName='%v'; stack=\n%v", synth, ok, destAddr, destServerBaseName, stack()) // worked at least once 055
		}
	}

	if !ok {
		if !s.cfg.ServerAutoCreateClientsToDialOtherServers {
			alwaysPrintf("yikes! Server did not find (and auto-cli off) server='%v' destAddr='%v' in remote2pair: '%v'", s.name, destAddr, s.remote2pair.GetKeySlice())
		} else {
			//alwaysPrintf("yikes! '%v' (%p)Server did not find destAddr (auto-cli on) destAddr='%v' in remote2pair: '%v'", s.name, s, destAddr, s.remote2pair.GetKeySlice())
		}
		return nil, nil, "", "", false
	}
	//vv("ok true in Server.destAddrToSendCh(destAddr='%v') -> sendCh=%p", destAddr, pair.SendCh)
	// INVAR: ok is true
	if pair == nil {
		panic("why is pair nil?")
	}
	if pair.halt == nil {
		panic("why is pair.halt nil?")
	}
	//haltCh = s.halt.ReqStop.Chan // this is the whole server! ugh! not what we want.
	haltCh = pair.halt.ReqStop.Chan // this is the 1-1 tcp socket. This is what we want.
	from = local(pair.Conn)
	to = remote(pair.Conn)
	//sendCh = pair.SendCh
	sendCh = pair.loopy
	return
}

type oneWaySender interface {
	destAddrToSendCh(destAddr string) (sendCh *LoopComm, haltCh chan struct{}, to, from string, ok bool)
	NewTimer(dur time.Duration) (ti *SimTimer)
}

// allow simnet to properly classify LoneCli vs autocli
// associted with server peers.
const auto_cli_recognition_prefix = "auto-cli-from-"

// findAutoCliPair finds a live connection that an auto-client
// opened between localhost and dest, in either direction. The
// names end in a random suffix (fromToAutoCliName), so match on
// the fixed prefix; rebuilding the name could never match (CR-D-90).
func (s *Server) findAutoCliPair(network, localhost, dest string) (*rwPair, bool) {
	prefixes := []string{
		network + "://" + auto_cli_recognition_prefix + localhost + "-to-" + dest + "___",
		network + "://" + auto_cli_recognition_prefix + dest + "-to-" + localhost + "___",
	}
	for _, key := range s.remote2pair.GetKeySlice() {
		for _, prefix := range prefixes {
			if !strings.HasPrefix(key, prefix) {
				continue
			}
			if pair, ok := s.remote2pair.Get(key); ok && pair != nil &&
				(pair.halt == nil || !pair.halt.ReqStop.IsClosed()) {
				return pair, true
			}
		}
	}
	return nil, false
}

func (s *Server) fromToAutoCliName(from, dest string) string {
	if faketime && s.cfg.UseSimNet {
		//simn := s.cfg.GetSimnet()
		// NewCallID uses blake3rand which gets
		// re-seeded on each new scenario... use as a
		// deterministic stand-in for now;
		// since we don't have an interface into the simnet to ask
		// its main goroutine for a simple psuedo random number without alot of
		// channel work.
		return auto_cli_recognition_prefix + from + "-to-" + dest + "___" + NewCallID("")
	}
	return auto_cli_recognition_prefix + from + "-to-" + dest + "___" + cryRand15B()
}

// SendOneWayMessage is the same as SendMessage above except that it
// takes a fully prepared msg to avoid API churn when new HDR fields are
// added/needed. msg.HDR.Type must be >= CallOneWay (100), to try and
// catch mis-use of this when the user actually wants a round-trip call.
//
// SendOneWayMessage only sets msg.HDR.From to its correct value.
//
// As a facility to prevent deadlock when both cli and srv are
// trying to send and both have full OS read buffers, the
// pump.go peerbackPump loop will call here with errWriteDur == -2.
// In this case, if the send cannot pass msg to the send loop
// within 1 millisecond, we return ErrAntiDeadlockMustQueue
// along with the sendCh to send on in the background when
// the send loop becomes available. See pump.go and how
// it calls closeCktInBackgroundToAvoidDeadlock() to avoid
// deadlocks on circuit shutdown.
func (s *Server) SendOneWayMessage(ctx context.Context, msg *Message, errWriteDur time.Duration, forbidAutoCli bool) (madeNewAutoCli bool, ch *LoopComm, err error) {

	err, ch = sendOneWayMessage(s, ctx, msg, errWriteDur)
	if err == ErrNetConnectionNotFound {
		if forbidAutoCli || !s.cfg.ServerAutoCreateClientsToDialOtherServers {
			//vv("Server sendOneWayMessage got ErrNetConnectionNotFound and auto-dial out is %v (or forbidAutoCli = %v) ! msg.HDR.To='%v'", s.cfg.ServerAutoCreateClientsToDialOtherServers, forbidAutoCli, msg.HDR.To)
			return
		}
		if strings.Contains(msg.HDR.To, auto_cli_recognition_prefix) {
			baseURL, _ := autoCliToBaseURL(msg.HDR.To)
			if baseURL != "" && baseURL != msg.HDR.To {
				err = fmt.Errorf("%v: it will never work to dial client-to-client! maybe we should be dialing baseURL='%v' instead of msg.HDR.To='%v'", ErrNetConnectionNotFound.Error(), baseURL, msg.HDR.To)
				return
			}
		}
		if !s.cfg.QuietTestMode {
			s.mut.Lock()
			lenAutoCli := len(s.autoClients) + 1
			s.mut.Unlock()
			_ = lenAutoCli
			alwaysPrintf("%v server(%p) did not find destAddr (msg.HDR.To='%v') in "+
				"remote2pair, but cfg.ServerAutoCreateClientsToDialOtherServers"+
				" is true so spinning up new client... for a total of %v autoClients", s.name, s, msg.HDR.To, lenAutoCli)
		}
		dest, err1 := ipaddr.StripNanomsgAddressPrefix(msg.HDR.To)
		panicOn(err1)

		// One auto-client dial per destination at a time: two
		// concurrent dials made duplicate connections whose
		// routes overwrote each other, reordering a circuit's
		// messages (CR-D-42). After waiting, use any connection
		// the other dialer made.
		gateAny, _ := s.autoCliDialGate.LoadOrStore(dest, make(chan struct{}, 1))
		gate := gateAny.(chan struct{})
		var cancelled <-chan struct{}
		if ctx != nil {
			cancelled = ctx.Done()
		}
		// The owner can block on network I/O. Let the other dialers
		// wait on a channel so cancellation and Simnet time can advance.
		select {
		case gate <- struct{}{}:
			defer func() { <-gate }()
		case <-cancelled:
			return false, nil, ctx.Err()
		case <-s.halt.ReqStop.Chan:
			return false, nil, ErrShutdown()
		}
		err, ch = sendOneWayMessage(s, ctx, msg, errWriteDur)
		if err != ErrNetConnectionNotFound {
			return
		}

		// note: simnet depends on auto_cli_recognition_prefix
		// to properly report auto-clients vs lone-cli in the
		// reporting/diagnostics calls. Hence leave this prefix in place.
		//cliName := auto_cli_recognition_prefix + s.name + "-to-" + dest
		cliName := s.fromToAutoCliName(s.name, dest)
		ccfg := *s.cfg
		ccfg.ClientDialToHostPort = dest
		ccfg.BaseServerName = s.name
		ccfg.BaseServerAddr = s.LocalNetAddr().String()

		if errWriteDur > 0 {
			ccfg.ConnectTimeout = errWriteDur
		} else {
			if ctx != nil {
				deadline, ok := ctx.Deadline()
				if ok {
					now := time.Now()
					window := deadline.Sub(now)
					if window <= 0 {
						err = ErrTimeout
						return
					}
					ccfg.ConnectTimeout = window
				}
			}
		}
		//vv("auto cli setting ccfg.BaseServerAddr = '%v'", ccfg.BaseServerAddr)
		//vv("auto cliName = '%v'", cliName)
		// uses same serverBaseID so simnet can group same host simnodes.
		cli, err2 := NewClient(cliName, &ccfg)
		panicOn(err2)
		if err2 != nil {
			return
		}
		s.halt.AddChild(cli.halt)

		// does it matter than the net.Conn / rwPair is
		// running on a client instead of from the server?
		// as long as the registry for PeerServiceFunc is
		// shared between all local clients and servers,
		// it should not matter. So we force the client
		// to use the registrations of the server.
		// The localServiceNameMap must be shared; not
		// sure we can also share the u though.
		cli.PeerAPI = s.PeerAPI
		cli.notifies = s.notifies

		// have to Start() first to get the cli.conn setup.
		err2 = cli.StartWithCtx(ctx)
		if err2 != nil {
			s.halt.RemoveChild(cli.halt) // a failed dial (CR-D-87)
			//vv("cli.Start() got back err2='%v'", err2)
			return false, nil, err2
		}

		s.mut.Lock()
		madeNewAutoCli = true
		s.autoClients = append(s.autoClients, cli)
		s.mut.Unlock()

		key := remote(cli.conn)
		p := &rwPair{
			isAutoCli: true,
			pairID:    s.lastPairID.Add(1),
			Conn:      cli.conn.(net.Conn),
			SendCh:    cli.oneWayCh,
			from:      local(cli.conn),
			to:        key,
			loopy:     cli.loopy,
		}
		p.halt = idem.NewHalterNamed(fmt.Sprintf("auto-cli Server.rwPair(%p)", p))
		cli.halt.AddChild(p.halt) // causes shutdown lag; e.g. tube 707 test red.

		s.mut.Lock() // want these two set together atomically.
		s.remote2pair.Set(key, p)
		s.pair2remote.Set(p, key)
		s.mut.Unlock()

		var addMeCkt *Circuit
		s.cktWantsPair.Update(func(m map[string]*Circuit) {
			ckt, ok := m[key]
			if ok {
				addMeCkt = ckt
				ckt.setLoopyIfUnset(p.loopy)
				delete(m, key)
				//vv("not-great repaired: auto-cli just set ckt.loopy for late made rwPair: cktID= '%v'", ckt.CircuitID)
			}
		})
		gcCktWants(s.cktWantsPair)
		if addMeCkt != nil {
			select {
			case p.loopy.cktServedAdd <- addMeCkt:
			case <-s.halt.ReqStop.Chan:
				return
			}
		}

		if !s.registerAutoCliCleanup(cli, key, p) {
			return
		}

		//vv("%v started auto-client ok. trying send again... from:'%v'; to:'%v'e", s.name, p.from, p.to)
		err, ch = sendOneWayMessage(s, ctx, msg, errWriteDur)
	}
	return
}

// one difference from Client.oneWaySendHelper is that
// is that the client side applies backpressure in that
// it waits for the send loop to actually send.
//
// Update: The old default for errWriteDur of 30 msec (if nil) no
// longer applies. Server.SendMessage() retains it for
// goq use, but for keeping our memory low, we want
// back-pressure. Also to not have to allocate a DoneCh
// when we don't need/want one, we avoid the
// 30 msec default.
//
// So the new errWriteDur parameter is a value
// of type Duration (which is int64) rather than a pointer *Duration.
// The modes:
//
//	 0: block until the message has been written (back-pressure).
//	-1: do not block; the canonical "never block" value.
//	    With Config.SendChannelBufferSlots > 0 the hand-off to the
//	    connection's send loop never waits: if its queue is full
//	    (the peer stopped reading) we return ErrSendQueueFull and
//	    the message is not sent. On an unbuffered connection (the
//	    default) the hand-off itself still waits for the send loop.
//	-2: internal: what pump.go promotes -1 to when closing circuits:
//	    try once, else return ErrAntiDeadlockMustQueue and the send
//	    channel, for the caller to queue the send in the background.
//	>0: a write deadline: msg.HDR.Deadline is set to now+errWriteDur
//	    (or kept, if already earlier). The send loop enforces any
//	    non-zero HDR.Deadline: a message still queued then is failed
//	    unwritten (ErrSendTimeout in msg.LocalErr), and a write
//	    stalled then is abandoned (closing the connection if part of
//	    the frame went out). With SendChannelBufferSlots > 0 the
//	    hand-off never waits, as for -1; unbuffered, the hand-off
//	    and the wait for the write both end by the deadline.
func sendOneWayMessage(s oneWaySender, ctx context.Context, msg *Message, errWriteDur time.Duration) (error, *LoopComm) {

	//if msg.HDR.Serial == 0 {
	// nice to do this, but test 004, 014, 015 crash then and need attention.
	//panic("Serial 0 not allowed! must issueSerial() numbers!")
	//}

	if msg.HDR.Typ < 100 {
		return ErrWrongCallTypeForSendMessage, nil
	}

	destAddr := msg.HDR.To
	// abstract this for Client/Server symmetry
	sendCh, haltCh, to, from, ok := s.destAddrToSendCh(destAddr)
	if !ok {
		// srv_test.go:651
		//vv("could not find destAddr='%v' in from our s.destAddrToSendCh() call.", destAddr)
		return ErrNetConnectionNotFound, nil
	}
	if sendCh == nil || sendCh.sendCh == nil {
		panic("cannot have sendCh == nil here")
	}
	if to != destAddr {
		// re-write the unNAT-ed (or re-NAT-ed!) addresses
		// so that sendLoop does not have to.
		msg.HDR.To = to
	}

	msg.HDR.From = from

	//vv("send message attempting to send %v bytes to '%v'", len(data), destAddr)

	// HDR.Deadline: a positive errWriteDur is a deadline
	// for this message. The send loop enforces any
	// non-zero HDR.Deadline: a message still queued at its
	// deadline is failed unwritten, and a stalled write is
	// abandoned at it (see workspace.sendMessage).
	if errWriteDur > 0 {
		dl := time.Now().Add(errWriteDur)
		if msg.HDR.Deadline.IsZero() || dl.Before(msg.HDR.Deadline) {
			msg.HDR.Deadline = dl
		}
	}

	// Specular Bug 8: with a buffered send channel
	// (Config.SendChannelBufferSlots > 0), errWriteDur -1
	// ("do not block") and > 0 never block the caller.
	// If the connection's queue is full -- its peer has
	// stopped reading -- the message is not sent and we
	// say so, rather than freezing the caller (e.g. a
	// Raft event loop that must keep serving other peers).
	if cap(sendCh.sendCh) > 0 && (errWriteDur == -1 || errWriteDur > 0) {
		select {
		case sendCh.sendCh <- msg:
			return nil, nil
		case <-haltCh:
			return ErrShutdown(), nil
		case <-ctx.Done():
			return ErrContextCancelled, nil
		default:
			return ErrSendQueueFull, nil
		}
	}

	// An errWriteDur == -2 is a special case: it
	// means that pump.go is trying to
	// close a circuit, which solves this problem:
	// if instead we block, this can result in
	// a distributed deadlock where two senders both block
	// their read loops trying to close circuits.
	// pump.go and any caller using -1 is/must be prepared
	// to queue a background close instead on default.
	if errWriteDur == -2 {
		// turns out we can deadlock in a bubble
		// by using a simnet timer OR a real timer here, because
		// disposing of the timer can be blocked
		// if the simnet is in the middle of a synctest.Wait,
		// and our caller is holding a mutex... which is
		// not supposed to be blocking but is...? on go1.24.3;
		// might be better in go1.25.0.
		//timeout := s.NewTimer(time.Millisecond)
		//timeout := time.NewTimer(time.Millisecond)
		//if timeout == nil {
		// happens on system shutdown
		//	return ErrShutdown(), nil
		//}
		// we can just let the GC get it in Go >= 1.23
		//defer timeout.Discard()

		select {
		case sendCh.sendCh <- msg:
			return nil, nil
		case <-haltCh:
			//vv("errWriteDur == -2: shutting down on haltCh = %p", haltCh)
			return ErrShutdown(), nil
		case <-ctx.Done():
			return ErrContextCancelled, nil

			// use default: now to avoid simnet/synctest
			// deadlock, i.e. not: case <-timeout.C; for 402 membership_test
		default:
			return ErrAntiDeadlockMustQueue, sendCh
		}
	} else {
		//vv("sendOneWayMessage about to select on sendCh = %p", sendCh.SendCh)

		// paused 17 minutes here!? might be shutdown logical race.
		// ah probable fix: p.halt specifically for the pair
		// made at srv.go:2186 in SendOneWayMessage(); and
		// Server.destAddrToSendCh() at srv.go:2059 was for the
		// whole server and not the client specific pair/socket!
		// both could account for not cleaning up client sockets
		// promptly and thus getting wedged trying to send on them.
		// An unbuffered hand-off with errWriteDur > 0 waits
		// at most until the message's deadline.
		var handoffTimeoutCh <-chan time.Time
		if errWriteDur > 0 {
			handoff := s.NewTimer(time.Until(msg.HDR.Deadline))
			if handoff == nil {
				return ErrShutdown(), nil // system shutdown
			}
			defer handoff.Discard()
			handoffTimeoutCh = handoff.C
		}
		select {
		case sendCh.sendCh <- msg:
			//vv("sendOneWayMessage did send on sendCh = %p", sendCh.SendCh)
		case <-handoffTimeoutCh:
			return ErrSendTimeout, nil
		case <-haltCh:
			//vv("shutting down on haltCh = %p", haltCh)
			return ErrShutdown(), nil
		case <-ctx.Done():
			return ErrContextCancelled, nil
		}
	}

	if errWriteDur < 0 {
		return nil, nil
	}

	// so we need channel
	var doneCh <-chan struct{}
	var timeoutCh <-chan time.Time
	if msg.DoneCh == nil {
		// user does not want notifying
		doneCh = make(<-chan struct{})
	} else {
		// use wants notifying: use the chan they gave us.
		doneCh = msg.DoneCh.WhenClosed()
	}
	if errWriteDur > 0 {
		timeout := s.NewTimer(errWriteDur)
		if timeout == nil {
			// happens on system shutdown
			return ErrShutdown(), nil
		}
		defer timeout.Discard()
		timeoutCh = timeout.C
	}

	//vv("srv SendMessage about to wait %v to check on connection.", errWriteDur)
	select {
	case <-doneCh:
		//vv("srv SendMessage got back msg.LocalErr = '%v'", msg.LocalErr)
		return msg.LocalErr, nil
	case <-timeoutCh:
		//vv("srv SendMessage timeout after waiting %v", errWriteDur)
		return ErrSendTimeout, nil
	case <-ctx.Done():
		return ErrContextCancelled, nil
	case <-haltCh:
		return ErrShutdown(), nil
	}
	return nil, nil
}

// NewServer will keep its own copy of
// config. If config is nil, the
// server will make its own upon Start().
func NewServer(name string, config *Config) *Server {

	var cfg *Config
	if config != nil {
		clone := *config // cfg.shared is a pointer to enable this shallow copy.
		cfg = &clone
	} else {
		// why defer this to Start()? needed for serverBaseID now. previously was lazy
		cfg = NewConfig()
	}
	cfg.serverBaseID = NewCallID("")

	s := &Server{
		name:         name,
		cfg:          cfg,
		remote2pair:  NewMutexmap[string, *rwPair](),
		pair2remote:  NewMutexmap[*rwPair, string](),
		cktWantsPair: NewMutexmap[string, *Circuit](),

		RemoteConnectedCh: make(chan *ServerClient, 20),

		callme2map:                   NewMutexmap[string, TwoWayFunc](),
		callme1map:                   NewMutexmap[string, OneWayFunc](),
		callmeServerSendsDownloadMap: NewMutexmap[string, ServerSendsDownloadFunc](),
		callmeUploadReaderMap:        NewMutexmap[string, UploadReaderFunc](),
		callmeBistreamMap:            NewMutexmap[string, BistreamFunc](),

		unNAT: NewMutexmap[string, string](),
	}
	s.halt = idem.NewHalterNamed(fmt.Sprintf("Server(%v %p)", name, s))

	s.notifies = newNotifies(notClient, s)
	// allow nil config still, since the above does.
	useSimNet := false
	if cfg != nil {
		useSimNet = cfg.UseSimNet
		// always have cfg above, to assign serverBaseID
		//} else {
		//	alwaysPrintf("warning: nil cfg, so useSimNet off.")
	}
	s.PeerAPI = newPeerAPI(s, notClient, useSimNet, name, "")
	return s
}

func (s *Server) RegisterServerSendsDownloadFunc(name string, callme ServerSendsDownloadFunc) {
	s.callmeServerSendsDownloadMap.Set(name, callme)
}

func (s *Server) RegisterBistreamFunc(name string, callme BistreamFunc) {
	s.callmeBistreamMap.Set(name, callme)
}

// Register2Func tells the server about a func or method
// that will have a returned Message value. See the
// [TwoWayFunc] definition.
func (s *Server) Register2Func(serviceName string, callme2 TwoWayFunc) {
	s.callme2map.Set(serviceName, callme2)
}

// Register1Func tells the server about a func or method
// that will not reply. See the [OneWayFunc] definition.
func (s *Server) Register1Func(serviceName string, callme1 OneWayFunc) {
	//vv("Register1Func called with callme1 = %p", callme1)
	s.callme1map.Set(serviceName, callme1)
}

// RegisterUploadReaderFunc tells the server about a func or method
// to handle uploads. See the
// [UploadReaderFunc] definition.
func (s *Server) RegisterUploadReaderFunc(name string, callmeUploadReader UploadReaderFunc) {
	s.callmeUploadReaderMap.Set(name, callmeUploadReader)
}

// Start has the Server begin receiving and processing RPC calls.
// The Config.ServerAddr tells us what host:port to bind and listen on.
func (s *Server) Start() (serverAddr net.Addr, err error) {
	//vv("Server.Start() called. name='%v' serverBaseID='%v'", s.name, s.cfg.serverBaseID)
	if s.cfg == nil {
		// we do this in NewServer now, but leave this here
		// in case we revert/realize why we didn't eagerly instantiate
		// it there before... might have to do with cli and srv
		// sharing a config.
		s.cfg = NewConfig()
	}

	if s.cfg.UseSimNet {
		// turn off TLS for sure under simnet.
		s.cfg.TCPonly_no_TLS = true
	}

	s.cfg.srvStartingDir, err = os.Getwd()
	if err != nil {
		return nil, fmt.Errorf("rpc25519.Server.Start() could not Getwd(): '%v'", err)
	}
	dataDir, err := GetServerDataDir()
	if err != nil {
		return nil, fmt.Errorf("rpc25519.Server.Start() could "+
			"not GetDataDir(): '%v'", err)
	}
	s.cfg.srvDataDir = dataDir
	if !dirExists(s.cfg.srvDataDir) {
		err = os.MkdirAll(s.cfg.srvDataDir, 0700)
		if err != nil {
			return nil, fmt.Errorf("rpc25519.Server.Start() could "+
				"not make the server data directory '%v': '%v'",
				s.cfg.srvDataDir, err)
		}
	}

	if s.cfg.ServerAddr == "" {
		panic(fmt.Errorf("no ServerAddr specified in Server.cfg"))
	}
	boundCh := make(chan net.Addr, 1)
	//vv("about to call runServerMain")
	go s.runServerMain(s.cfg.ServerAddr, s.cfg.TCPonly_no_TLS, s.cfg.CertPath, boundCh)

	select {
	case serverAddr = <-boundCh:

		s.mut.Lock()
		s.netAddr = serverAddr
		s.mut.Unlock()

		// Important about the following, case <-time.After(10 * time.Second).
		// The simnet not necessarily inititiazed yet,
		// since that happens in runServerMain() just launched above.
		// So this next time.After() needs to be an
		// exception to using s.TimeAfter() which would
		// put it through the simnet. This is fine.
		// This is just a bootstrapping thing. We are not
		// involved in network communication because
		// the caller won't do net comms until this
		// select responds that server has bound its port.
	case <-time.After(10 * time.Second):

		err = fmt.Errorf("server could not bind '%v' after 10 seconds", s.cfg.ServerAddr)
	}
	//vv("Server.Start() returning. serverAddr='%v'; err='%v'", serverAddr, err)
	return
}

// Close asks the Server to shut down.
func (s *Server) Close() error {
	//vv("Server.Close() '%v' called.", s.name)

	// simnet_server.go:36 already does this, if started.
	//if s.simnet != nil && s.simnode != nil {
	//	const wholeHost = true
	//	s.simnet.alterCircuit(s.simnode.name, SHUTDOWN, wholeHost)
	//}

	if s == nil {
		return nil
	}

	s.pair2remote.Update(func(m map[*rwPair]string) {
		for pair := range m {
			pair.halt.RequestStop()
		}
	})

	// ask any sub components (peer pump loops) to stop;
	// give them all up to 500 msec.
	//vv("%v about to s.halt.StopTreeAndWaitTilDone()", s.name)
	if s.halt != nil {

		//vv("%v: about to stop-tree and wait: %v", s.name, s.halt.RootString())

		// 0 dur okay now that cli.go:591 g.pair.halt.Done.Close() happens.
		s.halt.StopTreeAndWaitTilDone(0, nil, nil)
		// so preferrable to this in that we close everything for sure/
		// catch leaks sooner, plus synctest does not barf on leftover goroutines.
		//s.halt.StopTreeAndWaitTilDone(500*time.Millisecond, nil, nil)

		//vv("%v back from s.halt.StopTreeAndWaitTilDone()", s.name)
		// try to prevent alot of hanging on... but maybe we are leaking goro?
		//s.halt.ReqStop.Close()
	}

	if s.cfg.UseQUIC {
		s.cfg.shared.mut.Lock()
		// Release only a reference this server took, and only once.
		if s.holdsSharedQUIC && !s.cfg.shared.isClosed {
			s.holdsSharedQUIC = false
			s.cfg.shared.shareCount--
			//vv("s.cfg.shared.shareCount = '%v' for '%v'", s.cfg.shared.shareCount, s.name)
			if s.cfg.shared.shareCount == 0 {
				s.cfg.shared.quicTransport.Conn.Close()
				s.cfg.shared.isClosed = true
				//vv("s.cfg.shared.quicTransport.Conn.Close() called for '%v'.", s.name)
			}
		}
		s.cfg.shared.mut.Unlock()
	}
	//vv("Server.Close() called; caller='%v'; s.halt=%p", fileLine(2), s.halt)
	s.halt.ReqStop.Close()
	s.mut.Lock() // avoid data race
	if s.cfg.UseSimNet {
		// no lsn in use.
	} else {
		s.lsn.Close() // cause runServerMain listening loop to exit.
	}
	// close down any automatically started cluster/grid clients
	for _, cli := range s.autoClients {
		cli.Close()
	}
	s.mut.Unlock()
	<-s.halt.Done.Chan // 101_gosimnet_basics blocked here on shutdown without the StopTreeAndWaitTilDone() above.

	return nil
}

// http CONNECT -> hijack to TCP stuff, from net/rpc

const (
	// Defaults used by HandleHTTP
	DefaultRPCPath = "/_goRPC_"
)

// Can connect to RPC service using HTTP CONNECT to rpcPath.
var connectedToGoRPC = "200 Connected to Go RPC"

// ServeHTTP implements an [http.Handler] that answers RPC requests.
func (server *Server) ServeHTTP(w http.ResponseWriter, req *http.Request) {
	if req.Method != "CONNECT" {
		w.Header().Set("Content-Type", "text/plain; charset=utf-8")
		w.WriteHeader(http.StatusMethodNotAllowed)
		io.WriteString(w, "405 must CONNECT\n")
		return
	}
	conn, _, err := w.(http.Hijacker).Hijack()
	if err != nil {
		log.Print("rpc hijacking ", req.RemoteAddr, ": ", err.Error())
		return
	}
	io.WriteString(conn, "HTTP/1.0 "+connectedToGoRPC+"\n\n")
	server.serveConn(conn)
}

// for cancelling via context; now
// also for streaming from cli to server.
type inflight struct {
	mut sync.Mutex

	// map callID to *callctx
	activeCalls map[string]*callctx
}

type callctx struct {
	callID     string
	added      time.Time
	callSubj   string
	cancelFunc context.CancelFunc
	deadline   time.Time
	ctx        context.Context

	lastStreamPart int64
	streamCh       chan *Message
}

func (s *Server) registerInFlightCallToCancel(msg *Message, cancelFunc context.CancelFunc, ctx context.Context) {

	//vv("top registerInFlightCallToCancel(msg='%v')", msg.HDR.String())

	s.inflight.mut.Lock()
	defer s.inflight.mut.Unlock()

	if s.inflight.activeCalls == nil {
		s.inflight.activeCalls = make(map[string]*callctx)
	}

	// this might be the 2nd time here for the CallUploadBegin,
	// now that we have the cancelFunc made.
	cc, ok := s.inflight.activeCalls[msg.HDR.CallID]

	if !ok {
		// first time here: cancelFunc and ctx will be nil
		// for CallUploadBegin, but not for others.
		cc = &callctx{
			callID:         msg.HDR.CallID,
			added:          time.Now(),
			callSubj:       msg.HDR.Subject,
			ctx:            ctx,
			cancelFunc:     cancelFunc,
			lastStreamPart: msg.HDR.StreamPart,
		}

		switch msg.HDR.Typ {
		case CallUploadBegin, CallRequestBistreaming:
			// give it lots of room because to keep FIFO
			// we need the read loop to post here directly,
			// without starting goroutines to service the stream.
			streamChan := make(chan *Message, 10_000)
			// must queue ourselves to be sure we are
			// process first.
			streamChan <- msg // large new buffer above, cannot block.
			cc.streamCh = streamChan
			msg.HDR.streamCh = streamChan
		}
		if ctx != nil {
			dl, ok := ctx.Deadline()
			if ok {
				cc.deadline = dl
			}
		}
	} else {
		// second time here, this is a CallUploadBegin,
		// and now we have ctx and cancelFunc
		if ctx != nil {
			dl, ok := ctx.Deadline()
			if ok {
				cc.deadline = dl
			}
			cc.ctx = ctx
		}
		cc.cancelFunc = cancelFunc
	}

	s.inflight.activeCalls[msg.HDR.CallID] = cc
	return
}

func (s *Server) noLongerInFlight(callID string) {
	s.cancelCallID(callID)
}

// PRE: s.inflight.mut is NOT held. Inside this func, we update
// inflight after cancelling the call, all while holding
// the inflight mut so this is atomic. Even if callID has
// no cancelFunc it will be deleted from the inflight.activeCalls
// map.
func (s *Server) cancelCallID(callID string) {

	s.inflight.mut.Lock()
	defer s.inflight.mut.Unlock()

	if s.inflight.activeCalls == nil {
		s.inflight.activeCalls = make(map[string]*callctx)
		return
	}

	cc, ok := s.inflight.activeCalls[callID]
	if !ok {
		return
	}
	if cc.cancelFunc != nil {
		cc.cancelFunc()
	}
	delete(s.inflight.activeCalls, callID)
}

func (s *rwPair) beginReadStream(
	ctx context.Context,
	callmeUploadReaderFunc UploadReaderFunc,
	req *Message,
	reply *Message,
) (err error) {

	//vv("beginReadStream internal TwoFunc top.")

	// Now the StreamBegain call itself is in the queue,
	// to ensure FIFO order of the stream messages.
	// So we don't need a separate call to s.callmeUploadReader before
	// the loop; everything can be handled uniformly.

	hdr0 := &req.HDR
	//ctx := req.HDR.Ctx
	var msgN *Message
	bytesRead := 0
	var last *Message
	callID := req.HDR.CallID

	// when we exit, tell the user func to cleanup after this callID
	defer callmeUploadReaderFunc(nil, nil, nil, callID)

	for i := int64(0); last == nil; i++ {

		// get streaming messages from the processWork() goroutine,
		// when it calls handleUploadParts().
		select {
		case msgN = <-hdr0.streamCh:
			if i == 0 {
				ctx = msgN.HDR.Ctx
				if msgN != req {
					panic("req should be first in the queue!")
				}
			} else {
				msgN.HDR.Ctx = ctx
			}
		case <-ctx.Done():
			// allow call cancellation.
			return fmt.Errorf("context cancelled")
		}
		bytesRead += len(msgN.JobSerz)

		hdrN := &msgN.HDR

		if hdrN.StreamPart != i {
			panic(fmt.Errorf("MessageAPI_ReceiveFile: stream "+
				"out of sync, expected next StreamPart to be %v; "+
				"but we see %v.", i, hdrN.StreamPart))
		}
		// INVAR: we only get matching CallID messages here. Assert this.
		if i > 0 && hdrN.CallID != hdr0.CallID {
			panic(fmt.Errorf("hdr0.CallID = '%v', but "+
				"hdrN.CallID = '%v', at part %v", hdr0.CallID, hdrN.CallID, i))
		}

		switch hdrN.Typ {
		case CallUploadEnd:
			last = reply
			// since s.GetEmptyMessage() does not allocate the Args map.
			last.HDR.Args = map[string]string{}
		} // else leave last nil

		err = callmeUploadReaderFunc(ctx, msgN, last, "")
		if err != nil {
			return
		}
		if last != nil {
			//vv("on last, client set replyLast = '%#v'", reply)
			return
		}
	}
	return nil
}

type serverSendDownloadHelper struct {
	srv *Server
	job *job
	req *Message
	ctx context.Context

	template *Message
	mut      sync.Mutex
	nextPart int64
}

func (s *Server) newServerSendDownloadHelper(ctx context.Context, job *job) *serverSendDownloadHelper {
	msg := &Message{}
	// no DoneCh, as we send ourselves.

	req := job.req

	msg.HDR.Subject = req.HDR.Subject
	msg.HDR.ToServiceName = req.HDR.FromServiceName
	msg.HDR.ToPeerServiceNameVersion = req.HDR.FromPeerServiceNameVersion
	msg.HDR.FromServiceName = req.HDR.ToServiceName
	msg.HDR.FromPeerServiceNameVersion = req.HDR.ToPeerServiceNameVersion
	msg.HDR.To = req.HDR.From
	msg.HDR.From = req.HDR.To
	msg.HDR.Seqno = req.HDR.Seqno
	msg.HDR.CallID = req.HDR.CallID
	msg.HDR.Deadline, _ = ctx.Deadline()

	return &serverSendDownloadHelper{
		ctx:      ctx,
		job:      job,
		srv:      s,
		req:      req,
		template: msg,
	}
}

func (s *serverSendDownloadHelper) sendDownloadPart(ctx context.Context, msg *Message, last bool) error {
	//vv("serverSendDownloadHelper.sendDownloadPart called! last = %v", last)

	// return early if we are cancelled, rather
	// than wasting time or bandwidth.
	select {
	case <-ctx.Done():
		return ErrContextCancelled
	default:
	}

	s.mut.Lock()
	defer s.mut.Unlock()

	i := s.nextPart
	s.nextPart++

	// need to preserve Args and JobSerz, to allow
	// Echo Bistreamer test to work, for example.

	msg.HDR.Created = time.Now()
	msg.HDR.From = s.template.HDR.To
	msg.HDR.To = s.template.HDR.From
	msg.HDR.ToServiceName = s.template.HDR.ToServiceName
	//msg.HDR.ToPeerServiceNameVersion = s.template.HDR.ToPeerServiceNameVersion
	msg.HDR.FromServiceName = s.template.HDR.FromServiceName
	//msg.HDR.FromPeerServiceNameVersion = s.template.HDR.FromPeerServiceNameVersion
	// Args kept
	msg.HDR.Subject = s.template.HDR.Subject
	msg.HDR.Seqno = s.template.HDR.Seqno

	switch {
	case i == 0:
		msg.HDR.Typ = CallDownloadBegin
	case last:
		msg.HDR.Typ = CallDownloadEnd
	default:
		msg.HDR.Typ = CallDownloadMore
	}
	msg.HDR.CallID = s.template.HDR.CallID
	msg.HDR.Serial = issueSerial()

	msg.HDR.Deadline, _ = ctx.Deadline()
	msg.HDR.StreamPart = i

	//err := s.job.w.sendMessage(s.job.conn, msg, &s.srv.cfg.WriteTimeout)
	err := s.job.w.sendMessage(s.job.conn, msg, nil)
	if err != nil {
		alwaysPrintf("serverSendDownloadHelper.sendDownloadPart error(): sendMessage got err = '%v'", err)
	} else {
		//vv("serverSendDownloadHelper.sendDownloadPart end: sendMessage went OK! no error.")
	}
	return err
}

func (s *Server) respondToReqWithError(req *Message, job *job, description string) {
	req.HDR.From, req.HDR.To = req.HDR.To, req.HDR.From
	req.JobSerz = nil
	req.HDR.Typ = CallError
	req.HDR.Subject = description
	//err := job.w.sendMessage(job.conn, req, &s.cfg.WriteTimeout)
	err := job.w.sendMessage(job.conn, req, nil)
	_ = err
	// called by srv.go:893, for example.
	alwaysPrintf("CallError being sent back: '%v'", req.HDR.String())

	// sendfile will just keep coming, so kill the connection.
	// after a short pause to try and let the CallError through.
	// Hopefully client will get it first and do the disconnect
	// themselves; since then they will have TIME_WAIT and not
	// the server.
	ti := s.NewTimer(time.Second * 3)
	if ti == nil {
		// happens on system shutdown
		return
	}

	select {
	case <-ti.C:
	case <-job.pair.halt.ReqStop.Chan:
	}
	ti.Discard()
	job.pair.halt.ReqStop.Close()
}

// GetReads registers to get any received messages on ch.
// It is similar to GetReadIncomingCh but for when ch
// already exists and you do not want a new one.
// It filters for CallID
func (s *Server) GetReadsForCallID(ch chan *Message, callID string) {
	//vv("GetReads called! stack='\n\n%v\n'", stack())
	if cap(ch) == 0 {
		panic("ch must be bufferred")
	}
	s.notifies.notifyOnReadCallIDMap.set(callID, ch)
	//vv("Server s.notifies.notifyOnReadCallIDMap[%v] = %p", callID, ch)
}

func (s *Server) GetChanInterestedInCallID(callID string) (ch, errCh chan *Message) {
	//vv("Server.GetChanInterestedInCallID(callID='%v') called!", callID)
	ch, _ = s.notifies.notifyOnReadCallIDMap.get(callID)
	errCh, _ = s.notifies.notifyOnErrorCallIDMap.get(callID)
	return
}

func (s *Server) GetErrorsForCallID(ch chan *Message, callID string) {
	//vv("GetReads called! stack='\n\n%v\n'", stack())
	if cap(ch) == 0 {
		panic("ch must be bufferred")
	}
	s.notifies.notifyOnErrorCallIDMap.set(callID, ch)
}

func (s *Server) GetReadsForToPeerID(ch chan *Message, objID string) {
	//vv("GetReads called! ch=%p for objID='%v' stack='\n\n%v\n'", ch, objID, stack())
	if cap(ch) == 0 {
		panic("ch must be bufferred")
	}
	s.notifies.notifyOnReadToPeerIDMap.set(objID, ch)
}

func (s *Server) GetErrorsForToPeerID(ch chan *Message, objID string) {
	//vv("GetReads called! stack='\n\n%v\n'", stack())
	if cap(ch) == 0 {
		panic("ch must be bufferred")
	}
	s.notifies.notifyOnErrorToPeerIDMap.set(objID, ch)
}

func (s *Server) GetReadToExtantPeerServiceName(ch chan *Message, objID string) {
	//vv("GetReadToExtantPeerServiceName called! stack='\n\n%v\n'", stack())
	if cap(ch) == 0 {
		panic("ch must be bufferred")
	}
	s.notifies.notifyOnReadToExtantPeerServiceName.set(objID, ch)
}

func (s *Server) GetErrorToExtantPeerServiceName(ch chan *Message, objID string) {
	//vv("GetErrorToExtantPeerServiceName called! stack='\n\n%v\n'", stack())
	if cap(ch) == 0 {
		panic("ch must be bufferred")
	}
	s.notifies.notifyOnErrorToExtantPeerServiceName.set(objID, ch)
}

func (s *Server) UnregisterChannel(ID string, whichmap int) {

	switch whichmap {
	case CallIDReadMap:
		s.notifies.notifyOnReadCallIDMap.del(ID)
		//vv("Server Unregister s.notifies.notifyOnReadCallIDMap deleted %v", ID)
	case CallIDErrorMap:
		s.notifies.notifyOnErrorCallIDMap.del(ID)
	case ToPeerIDReadMap:
		s.notifies.notifyOnReadToPeerIDMap.del(ID)
	case ToPeerIDErrorMap:
		s.notifies.notifyOnErrorToPeerIDMap.del(ID)

	case ReadToExtantPeerServiceName:
		s.notifies.notifyOnReadToExtantPeerServiceName.del(ID)
	case ErrorToExtantPeerServiceName:
		s.notifies.notifyOnErrorToExtantPeerServiceName.del(ID)

	}
}

// LocalAddr retreives the local host/port that the
// Client is calling from.
// It is a part of the UniversalCliSrv interface.
func (s *Server) LocalAddr() string {
	s.mut.Lock()
	defer s.mut.Unlock()
	//vv("Server.LocalAddr returning '%v'", s.boundAddressString)
	return s.boundAddressString
}

func (s *Server) LocalNetAddr() net.Addr {
	s.mut.Lock()
	defer s.mut.Unlock()
	return s.netAddr
}

// RemoteAddr returns "" on the Server, because
// it is not well defined (which client? there can
// be many!) We still want to
// satisfy the UniveralCliSrv interface and
// let the Client help Peer users. Hence this stub.
// It is a part of the UniversalCliSrv interface.
func (s *Server) RemoteAddr() string {
	return "" // fragment.go StartRemotePeer() logic depends on this too.
}

// GetHostHalter returns the Servers's Halter
// control mechanism.
// It is a part of the UniversalCliSrv interface.
func (s *Server) GetHostHalter() *idem.Halter {
	return s.halt
}

// GetHostHalter returns the Client's Halter
// control mechanism.
// It is a part of the UniversalCliSrv interface.
func (s *Client) GetHostHalter() *idem.Halter {
	return s.halt
}

// RegisterPeerServiceFunc registers your
// PeerServiceFunc under the given name.
// Afterwards, it can be named in a call
// to start a local or remote peer.
// It is a part of the UniversalCliSrv interface.
func (s *Client) RegisterPeerServiceFunc(
	peerServiceName string,
	psf PeerServiceFunc,
) error {
	return s.PeerAPI.RegisterPeerServiceFunc(peerServiceName, psf)
}

// RegisterPeerServiceFunc registers your
// PeerServiceFunc under the given name.
// Afterwards, it can be named in a call
// to start a local or remote peer.
// It is a part of the UniversalCliSrv interface.
func (s *Server) RegisterPeerServiceFunc(
	peerServiceName string,
	psf PeerServiceFunc,
) error {

	return s.PeerAPI.RegisterPeerServiceFunc(peerServiceName, psf)
}

// StartLoalPeer creates and returns a local Peer,
// optionally establishing the Circuit in accordance
// with the requestedCircuit Message. Primarily
// requestedCircuit is used internally by the
// the system. It can be nil; no Circuit will be built.
//
// StartLoalPeer is a part of the Peer/Circuit/Fragment API.
// It is a part of the UniversalCliSrv interface.
func (s *Client) StartLocalPeer(
	ctx context.Context,
	peerServiceName string,
	peerServiceNameVersion string,
	requestedCircuit *Message,
	localPeerName string,
	preferExtant bool,

) (lpb *LocalPeer, err error) {

	return s.PeerAPI.StartLocalPeer(ctx, peerServiceName, peerServiceNameVersion, requestedCircuit, localPeerName, preferExtant)
}

func (s *Client) GetLocalPeers(peerServiceName string) (lpbs []*LocalPeer) {
	return s.PeerAPI.GetLocalPeers(peerServiceName)
}
func (s *Server) GetLocalPeers(peerServiceName string) (lpbs []*LocalPeer) {
	return s.PeerAPI.GetLocalPeers(peerServiceName)
}

// StartLoalPeer creates and returns a local Peer,
// optionally establishing the Circuit in accordance
// with the requestedCircuit Message. Primarily
// requestedCircuit is used internally by the
// the system. It can be nil; no Circuit will be built.
//
// StartLoalPeer is a part of the Peer/Circuit/Fragment API.
// It is a part of the UniversalCliSrv interface.
func (s *Server) StartLocalPeer(
	ctx context.Context,
	peerServiceName string,
	peerServiceNameVersion string,
	requestedCircuit *Message,
	localPeerName string,
	preferExtant bool,

) (lpb *LocalPeer, err error) {

	return s.PeerAPI.StartLocalPeer(ctx, peerServiceName, peerServiceNameVersion, requestedCircuit, localPeerName, preferExtant)
}

// StartRemotePeer bootstraps a remote Peer without
// establishing a Circuit with it. You should prefer
// StartRemotePeerAndGetCircuit to avoid a 2nd network
// roundtrip, if you can.
//
// This creates a remote Peer in the Peer/Circuit/Fragment API.
// It is a part of the UniversalCliSrv interface.
func (s *Client) StartRemotePeer(
	ctx context.Context,
	peerServiceName,
	peerServiceNameVersion,
	remoteAddr string,
	waitUpTo time.Duration,
	preferExtant bool,

) (remotePeerURL, RemotePeerID string, madeNewAutoCli bool, onlyPossibleAddr string, err error) {

	return s.PeerAPI.StartRemotePeer(ctx, peerServiceName, peerServiceNameVersion, remoteAddr, waitUpTo, preferExtant)
}

// StartRemotePeer bootstraps a remote Peer without
// establishing a Circuit with it. You should prefer
// StartRemotePeerAndGetCircuit to avoid a 2nd network
// roundtrip, if you can.
//
// This creates a remote Peer in the Peer/Circuit/Fragment API.
// It is a part of the UniversalCliSrv interface.
func (s *Server) StartRemotePeer(
	ctx context.Context,
	peerServiceName,
	peerServiceNameVersion,
	remoteAddr string,
	waitUpTo time.Duration,
	preferExtant bool,

) (remotePeerURL, RemotePeerID string, madeNewAutoCli bool, onlyPossibleAddr string, err error) {

	return s.PeerAPI.StartRemotePeer(ctx, peerServiceName, peerServiceNameVersion, remoteAddr, waitUpTo, preferExtant)
}

// StartRemotePeerAndGetCircuit is the main way to bootstrap
// a remote Peer in the Peer/Circuit/Fragment API. It
// returns a ready-to-use Circuit with circuitName as
// its name. It is a part of the UniversalCliSrv interface.
func (s *Client) StartRemotePeerAndGetCircuit(
	lpb *LocalPeer,
	circuitName string,
	userString string,
	frag *Fragment,
	peerServiceName,
	peerServiceNameVersion,
	remoteAddr string,
	waitUpTo time.Duration,
	waitForAck bool,
	autoSendNewCircuitCh chan *Circuit,
	preferExtant bool,

) (ckt *Circuit, ackMsg *Message, madeNewAutoCli bool, onlyPossibleAddr string, err error) {
	defer func() {
		if ckt != nil {
			select {
			case s.cktServedAdd <- ckt:
			case <-s.halt.ReqStop.Chan:
			}
		}
	}()
	return s.PeerAPI.StartRemotePeerAndGetCircuit(
		lpb, circuitName, userString, frag, peerServiceName, peerServiceNameVersion, remoteAddr, waitUpTo, waitForAck, autoSendNewCircuitCh, preferExtant)
}

// StartRemotePeerAndGetCircuit is the main way to bootstrap
// a remote Peer in the Peer/Circuit/Fragment API. It
// returns a ready-to-use Circuit with circuitName as
// its name. It is a part of the UniversalCliSrv interface.
func (s *Server) StartRemotePeerAndGetCircuit(
	lpb *LocalPeer,
	circuitName string,
	userString string,
	frag *Fragment,
	peerServiceName,
	peerServiceNameVersion,
	remoteAddr string,
	waitUpTo time.Duration,
	waitForAck bool,
	autoSendNewCircuitCh chan *Circuit,
	preferExtant bool,

) (ckt *Circuit, ackMsg *Message, madeNewAutoCli bool, onlyPossibleAddr string, err error) {
	defer func() {
		if ckt != nil {
			if ckt.getLoopy() == nil {
				lpb.setLoopy(ckt)
			}
			if ckt.getLoopy() != nil {
				select {
				case ckt.getLoopy().cktServedAdd <- ckt:
				case <-s.halt.ReqStop.Chan:
				}
			} else {
				//vv("not-great: ckt.loopy nil at end of StartRemotePeerAndGetCircuit(), cktID='%v'", ckt.CircuitID)
			}
		}
	}()

	return s.PeerAPI.StartRemotePeerAndGetCircuit(
		lpb, circuitName, userString, frag, peerServiceName, peerServiceNameVersion, remoteAddr, waitUpTo, waitForAck, autoSendNewCircuitCh, preferExtant)
}

// PreferExtantRemotePeerGetCircuit is similar
// to StartRemotePeerAndGetCircuit, but we
// try to avoid starting a new peer because
// we assume that one is already running from
// server/process bootup. We just need
// to discover it by searching for the remotePeerServiceName.
//
// We will start one if there is not an existing
// peer, but otherwise we will talk to the
// extant peer on the remote. We always
// wait to hear from remote before returning,
// as as to supply the correct RemotePeerID
// (similar to using WaitForAck true
// in StartRemotePeerAndGetCircuit).
//
// This call is a part of the UniversalCliSrv interface.
func (s *Server) PreferExtantRemotePeerGetCircuit(
	callCtx context.Context,
	lpb *LocalPeer,
	circuitName string,
	userString string,
	frag *Fragment,
	peerServiceName,
	peerServiceNameVersion,
	remoteAddr string,
	waitUpTo time.Duration,
	autoSendNewCircuitCh chan *Circuit,
	waitForAck bool,

) (ckt *Circuit, ackMsg *Message, madeNewAutoCli bool, onlyPossibleAddr string, err error) {

	return s.PeerAPI.PreferExtantRemotePeerGetCircuit(
		callCtx, lpb, circuitName, userString, frag, peerServiceName, peerServiceNameVersion, remoteAddr, waitUpTo, autoSendNewCircuitCh, waitForAck)
}

// PreferExtantRemotePeerGetCircuit is similar
// to StartRemotePeerAndGetCircuit, but we
// try to avoid starting a new peer because
// we assume that one is already running from
// server/process bootup. We just need
// to discover it by searching for the remotePeerServiceName.
//
// We will start one if there is not an existing
// peer, but otherwise we will talk to the
// extant peer on the remote. We always
// wait to hear from remote before returning,
// as as to supply the correct RemotePeerID
// (similar to using WaitForAck true
// in StartRemotePeerAndGetCircuit).
//
// This call is a part of the UniversalCliSrv interface.
func (s *Client) PreferExtantRemotePeerGetCircuit(
	callCtx context.Context,
	lpb *LocalPeer,
	circuitName string,
	userString string,
	frag *Fragment,
	peerServiceName,
	peerServiceNameVersion,
	remoteAddr string,
	waitUpTo time.Duration,
	autoSendNewCircuitCh chan *Circuit,
	waitForAck bool,

) (ckt *Circuit, ackMsg *Message, madeNewAutoCli bool, onlyPossibleAddr string, err error) {

	return s.PeerAPI.PreferExtantRemotePeerGetCircuit(
		callCtx, lpb, circuitName, userString, frag, peerServiceName, peerServiceNameVersion, remoteAddr, waitUpTo, autoSendNewCircuitCh, waitForAck)
}

// GetConfig returns the Server's Config.
// It is a part of the UniversalCliSrv interface.
func (s *Server) GetConfig() *Config {
	return s.cfg
}

// GetConfig returns the Clients's Config.
// It is a part of the UniversalCliSrv interface.
func (c *Client) GetConfig() *Config {
	return c.cfg
}

// Used to be public, but data races forced
// a re-design to use the NewFragment on the LocalPeer.
// Just means doing peer.NewFragment() instead of peer.U.NewFragment().
func (s *Server) newFragment() (f *Fragment) {
	s.fragLock.Lock()
	defer s.fragLock.Unlock()
	return s.PeerAPI.newFragment()
}
func (s *Client) newFragment() (f *Fragment) {
	s.fragLock.Lock()
	defer s.fragLock.Unlock()
	return s.PeerAPI.newFragment()
}

func (s *Server) freeFragment(frag *Fragment) {
	s.fragLock.Lock()
	defer s.fragLock.Unlock()
	s.PeerAPI.freeFragment(frag)
}
func (s *Client) freeFragment(frag *Fragment) {
	s.fragLock.Lock()
	defer s.fragLock.Unlock()
	s.PeerAPI.freeFragment(frag)
}

func (s *Client) recycleFragLen() int {
	s.fragLock.Lock()
	defer s.fragLock.Unlock()
	return s.PeerAPI.recycleFragLen()
}
func (s *Server) recycleFragLen() int {
	s.fragLock.Lock()
	defer s.fragLock.Unlock()
	return s.PeerAPI.recycleFragLen()
}

func (s *Server) PingStats(remote string) *PingStat {
	pair, ok := s.remote2pair.Get(remote)
	if !ok {
		return nil
	}
	return &PingStat{
		LastPingSentTmu:     pair.lastPingSentTmu.Load(),
		LastPingReceivedTmu: pair.lastPingReceivedTmu.Load(),
	}
}

func (s *Server) AutoClients() (list []*Client, isServer bool) {
	isServer = true
	s.mut.Lock()
	defer s.mut.Unlock()

	for _, c := range s.autoClients {
		list = append(list, c)
	}
	return
}

func (c *Client) AutoClients() (list []*Client, isServer bool) {
	list = append(list, c)
	return
}

func (s *Server) GetServer() *Server {
	return s
}
func (s *Client) GetServer() *Server {
	return nil
}
func (s *Server) GetClient() *Client {
	return nil
}
func (s *Client) GetClient() *Client {
	return s
}

func (s *Server) ListClients() (remotes map[string]*Message, numRWPair int64) {
	remotes = make(map[string]*Message)
	numRWPair = s.numRWPair.Load()
	s.mut.Lock()
	s.remote2pair.ReadOnlyView(func(m map[string]*rwPair) {
		for remote, pair := range m {
			_ = pair
			remotes[remote] = nil // pair.debugFirstReadMsg
		}
	})
	s.mut.Unlock()
	return
}

func (s *Server) ClosePairsWithoutCircuits() {

	//vv("Server.ClosePairsWithoutCircuits() begin")
	//defer vv("Server.ClosePairsWithoutCircuits() end")

	s.mut.Lock()
	defer s.mut.Unlock()

	pairs := make(map[string]*rwPair)
	s.remote2pair.ReadOnlyView(func(m map[string]*rwPair) {
		for remote, pair := range m {
			pairs[remote] = pair
		}
	})

	if len(pairs) > 0 {
		//vv("Server.ClosePairsWithoutCircuits sees pair count: %v", len(pairs))
		for remote, pair := range pairs {
			_ = remote
			select {
			case pair.closePairIfNoCircuits <- struct{}{}:
				//vv("sent on pair.closePairIfNoCircuits: remote '%v'", remote)
			default:
			}
		}
	}
	return
}
