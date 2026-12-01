package zeusdb

import (
	"context"
	"errors"
	"fmt"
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

func startMemberWithConfig(t testing.TB, cfg tube.TubeConfig, name string, period time.Duration) (*Service, func()) {
	t.Helper()
	cfg.MyName = name
	cfg.PeerServiceName = tube.TUBE_CLIENT
	cfg.ClockDriftBound = 500 * time.Millisecond
	m := tube.NewRMember(t.Name(), &cfg)
	m.TestingAmCzarCh = nil
	if err := m.StartAndWait(); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	s, err := Attach(ctx, m, ConfigZeus{Retry: period, RAM_only: ramOnlyForTest})
	if err != nil {
		cancel()
		m.Czar.Halt.RequestStop()
		<-m.Czar.Halt.Done.Chan
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- s.Run(ctx) }()
	return s, sync.OnceFunc(func() {
		cancel()
		m.Czar.Halt.RequestStop()
		err := <-done
		if !errors.Is(err, ErrUnavailable) && !errors.Is(err, context.Canceled) {
			t.Errorf("service stopped: %v", err)
		}
		<-m.Czar.Halt.Done.Chan
	})
}
func waitRoster(t testing.TB, s *Service, n int) {
	t.Helper()
	var diag string
	for range 1000 {
		ready := false
		err := s.onLoop(t.Context(), func() {
			ready = s.leased() && len(s.m.ids) == n
			diag = fmt.Sprintf("observed=%+v active=%t grant=%+v activation=%v", s.observed, s.m != nil, s.grant, s.activationErr)
		})
		if err != nil {
			t.Fatal(err)
		}
		if ready {
			return
		}
		time.Sleep(100 * time.Millisecond)
	}
	t.Fatalf("%s did not acquire a %d-member lease: %s", s.id, n, diag)
}
