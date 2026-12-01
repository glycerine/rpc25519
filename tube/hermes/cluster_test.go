package hermes

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/glycerine/rpc25519/tube"
)

// ramOnlyForTest makes every member started through startMemberWithConfig a
// RAM-only replica, so that a whole harness can be rerun without YogaDB.
// These harnesses do not run in parallel.
var ramOnlyForTest bool

func useRAMOnly(t testing.TB) {
	t.Helper()
	prior := ramOnlyForTest
	ramOnlyForTest = true
	t.Cleanup(func() { ramOnlyForTest = prior })
}

func startMemberWithConfig(t testing.TB, cfg tube.TubeConfig, name string) (*Service, func()) {
	t.Helper()
	cfg.MyName = name
	cfg.PeerServiceName = tube.TUBE_CLIENT
	cfg.ClockDriftBound = 500 * time.Millisecond
	m := tube.NewRMember(t.Name(), &cfg)
	m.TestingAmCzarCh = nil // This harness consumes the production membership upcalls.
	if err := m.StartAndWait(); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	s, err := Attach(ctx, m, ConfigHermes{Retry: 150 * time.Millisecond, RAM_only: ramOnlyForTest})
	if err != nil {
		cancel()
		m.Czar.Halt.RequestStop()
		<-m.Czar.Halt.Done.Chan
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- s.Run(ctx) }()
	stop := sync.OnceFunc(func() {
		cancel()
		m.Czar.Halt.RequestStop()
		<-done
		<-m.Czar.Halt.Done.Chan
	})
	return s, stop
}

func waitInstalled(t testing.TB, s *Service, n int) {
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
