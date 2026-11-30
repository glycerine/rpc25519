//go:build synctest

package revamp

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/glycerine/rpc25519/tube"
)

// Exercise the actual HTTP codec and handlers using a virtual-time transport.
type httpRoutes struct {
	mu      sync.Mutex
	byName  map[string]*Service
	blocked string
}

func (h *httpRoutes) RoundTrip(q *http.Request) (*http.Response, error) {
	h.mu.Lock()
	s := h.byName[q.URL.Host]
	if q.URL.Host == h.blocked {
		s = nil
	}
	h.mu.Unlock()
	if s == nil {
		return nil, fmt.Errorf("no route to %s", q.URL.Host)
	}
	rec := httptest.NewRecorder()
	s.ServeHTTP(rec, q)
	return rec.Result(), nil
}

func TestTubeMembershipAndActivation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clus, _, leader, _ := tube.SetupTestClusterWithCustomConfig(nil, t, 3, 0, 815)
		defer clus.Close()
		routes := &httpRoutes{byName: map[string]*Service{}}
		tr := &HTTPTransport{Client: &http.Client{Transport: routes}, Endpoints: map[string]string{"member-a": "http://member-a", "member-b": "http://member-b", "member-c": "http://member-c"}}
		start := func(name string) (*Service, func()) {
			cfg := *clus.Cfg
			cfg.MyName = name
			cfg.PeerServiceName = tube.TUBE_CLIENT
			cfg.ClockDriftBound = 500 * time.Millisecond
			m := tube.NewRMember(t.Name(), &cfg)
			m.Start()
			ctx, cancel := context.WithCancel(context.Background())
			s, err := Attach(ctx, m, tr, 150*time.Millisecond)
			if err != nil {
				t.Fatal(err)
			}
			routes.mu.Lock()
			routes.byName[name] = s
			routes.mu.Unlock()
			done := make(chan error, 1)
			go func() { done <- s.Run(ctx) }()
			stop := sync.OnceFunc(func() {
				cancel()
				<-done
				m.Czar.Halt.RequestStop()
				<-m.Czar.Halt.Done.Chan
				routes.mu.Lock()
				delete(routes.byName, name)
				routes.mu.Unlock()
			})
			return s, stop
		}
		wait := func(s *Service, n int) {
			t.Helper()
			for range 400 {
				s.replica.mu.Lock()
				ok := s.replica.open() && len(s.replica.data.Members) == n
				s.replica.mu.Unlock()
				if ok {
					return
				}
				time.Sleep(100 * time.Millisecond)
			}
			cp, ver, e := s.store.Load(context.Background())
			t.Fatalf("no leased %d-member installation on %s; target=%v store=%+v v=%d err=%v", n, s.replica.id, s.replica.target(), cp, ver, e)
		}
		do := func(s *Service, q Request, want Result) {
			t.Helper()
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			got, err := s.Do(ctx, q)
			if err != nil || got != want {
				t.Fatalf("request %+v got %+v, %v; want %+v", q, got, err, want)
			}
		}
		a, stopA := start("member-a")
		if _, err := Attach(t.Context(), a.member, tr, a.period); err == nil {
			t.Fatal("attached two replicas to one incarnation")
		}
		defer stopA()
		wait(a, 1)
		do(a, Request{Key: "k", ID: 1, Kind: CAS, Write: Bytes("one")}, Result{Swapped: true})
		b, stopB := start("member-b")
		defer stopB()
		wait(b, 2)
		wait(a, 2)
		do(b, Request{Key: "k", ID: 2}, Result{Before: Bytes("one")})
		c, stopC := start("member-c")
		defer stopC()
		wait(a, 3)
		wait(b, 3)
		wait(c, 3)
		do(c, Request{Key: "k", ID: 3, Kind: CAS, Expect: Bytes("one"), Write: Bytes("two")}, Result{Before: Bytes("one"), Swapped: true})
		// Partition C's input. Two concurrent origins can invalidate one
		// another, but neither can complete without C's vote.
		routes.mu.Lock()
		routes.blocked = "member-c"
		routes.mu.Unlock()
		type response struct {
			result Result
			err    error
		}
		responses := make(chan response, 2)
		for i, svc := range []*Service{a, b} {
			go func() {
				ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
				defer cancel()
				result, err := svc.Do(ctx, Request{Key: "counter", ID: uint64(20 + i), Kind: FetchAdd, Write: Bytes("\x01")})
				responses <- response{result, err}
			}()
		}
		time.Sleep(500 * time.Millisecond)
		select {
		case result := <-responses:
			t.Fatalf("RMW completed during partition: %+v", result)
		default:
		}
		routes.mu.Lock()
		routes.blocked = ""
		routes.mu.Unlock()
		seen := map[Value]bool{}
		for range 2 {
			out := <-responses
			if out.err != nil {
				t.Fatal(out.err)
			}
			seen[out.result.Before] = true
		}
		if !seen[Value{}] || !seen[Bytes("\x01")] {
			t.Fatalf("two concurrent increments returned %v", seen)
		}

		stopA()
		clus.Nodes[leader].Close()
		<-clus.Nodes[leader].Halt.Done.Chan
		wait(b, 2)
		wait(c, 2)
		do(b, Request{Key: "counter", ID: 22}, Result{Before: Bytes("\x02")})
		do(b, Request{Key: "k", ID: 4}, Result{Before: Bytes("two")})
		do(c, Request{Key: "k", ID: 3, Kind: CAS, Expect: Bytes("one"), Write: Bytes("two")}, Result{Before: Bytes("one"), Swapped: true})
	})
}
