//go:build !synctest

package zeusdb

import (
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/glycerine/rpc25519/tube"
	"github.com/glycerine/vfs"
)

// Directory sync by jsync over real rpc25519 connections and real
// directories: a second member joins a tablespace that holds a megabyte and
// is given the founder's store directory through the jsync API, on whatever
// transport rpc25519 is configured for. The simulated-network tests cover
// the protocol; this one covers a real network. It waits out real leases, so
// it is skipped with -short.
func TestDirectorySyncByJsyncOverRealConnections(t *testing.T) {
	if testing.Short() {
		t.Skip("waits out real membership leases")
	}
	base := t.TempDir()
	t.Setenv("ZDB_PAXOS_DATA_DIR", base)
	t.Setenv("RPC25519_SERVER_DATA_DIR", base)
	t.Setenv("XDG_CONFIG_HOME", base)
	t.Setenv("ZEUSDB_DATA_DIR", "")
	cfg := tube.NewTubeConfigTest(3, t.Name(), false)
	cluster, _, _, _ := tube.SetupTestClusterWithCustomConfig(cfg, t, 3, 0, 0)
	t.Cleanup(cluster.Close)
	start := func(i int) *Service {
		memberCfg := *cfg
		memberCfg.NoDisk = false
		memberCfg.DataDir = filepath.Join(base, fmt.Sprintf("data-%d", i))
		memberCfg.RpcCfg = cfg.RpcCfg.CloneForNewServer()
		s, stop := startMemberWithConfig(t, memberCfg, fmt.Sprintf("member-%d", i), 150*time.Millisecond)
		t.Cleanup(stop)
		return s
	}
	tx := func(s *Service, program Transaction) Result {
		t.Helper()
		res, err := s.Transact(t.Context(), program)
		if err != nil {
			t.Fatal(err)
		}
		return res
	}

	a := start(0)
	waitRoster(t, a, 1)
	const records, size = 10, 100 << 10
	for i := range records {
		tx(a, Transaction{txPut(fmt.Sprintf("key-%02d", i), strings.Repeat("v", size))})
	}
	b := start(1)
	waitRoster(t, a, 2)
	waitRoster(t, b, 2)
	var taken syncStats
	if err := b.onLoop(t.Context(), func() { taken = b.lastSync }); err != nil {
		t.Fatal(err)
	}
	if taken.from != a.id || taken.bytes < records*size {
		t.Fatalf("the joining member was given %d bytes by %q; want the %d-byte store from %s by directory sync", taken.bytes, taken.from, records*size, a.id)
	}
	for i := range records {
		got := tx(b, Transaction{txGet(fmt.Sprintf("key-%02d", i))})
		if got.Before[0] == nil || len(got.Before[0].Val) != size {
			t.Fatalf("the joining member lacks key-%02d", i)
		}
	}
	tx(b, Transaction{txPut("after", "join")})
	if got := tx(a, Transaction{txGet("after")}); got.Before[0] == nil || string(got.Before[0].Val) != "join" {
		t.Fatal("a write through the new member did not reach the founder")
	}

	// Both members still own their stores. The founder pushed its directory
	// while it held the lock on a file inside it, and such a lock is gone as
	// soon as its holder closes any descriptor for the file, which reading
	// the file for a push does. So lock files are not pushed.
	for who, s := range map[string]*Service{"the founder, which gave its directory,": a, "the member that was given the directory": b} {
		var dir string
		if err := s.onLoop(t.Context(), func() { dir = s.disk.path }); err != nil {
			t.Fatal(err)
		}
		for _, name := range []string{lockName, "FLEXDB.LOCK"} {
			if !heldAgainstOtherProcesses(t, filepath.Join(dir, name)) {
				t.Fatalf("%s no longer holds %s: a second process could open its store", who, name)
			}
		}
	}
}

// TestStoreLockHelper runs in a second process. It tries to take the lock on
// the file named in the environment, as a second replica started on the same
// store directory would, and exits with 3 if somebody holds it.
func TestStoreLockHelper(t *testing.T) {
	path := os.Getenv("ZEUSDB_TEST_STORE_LOCK")
	if path == "" {
		t.Skip("a helper for heldAgainstOtherProcesses")
	}
	lock, err := vfs.Default.Lock(path)
	if err != nil {
		os.Exit(3)
	}
	lock.Close()
	os.Exit(0)
}

// heldAgainstOtherProcesses reports whether a second process is refused the
// lock on the file at path.
func heldAgainstOtherProcesses(t *testing.T, path string) bool {
	t.Helper()
	cmd := exec.Command(os.Args[0], "-test.run=^TestStoreLockHelper$")
	cmd.Env = append(os.Environ(), "ZEUSDB_TEST_STORE_LOCK="+path)
	err := cmd.Run()
	if err == nil {
		return false
	}
	if exit, ok := err.(*exec.ExitError); ok && exit.ExitCode() == 3 {
		return true
	}
	t.Fatalf("the process that tries the lock: %v", err)
	return false
}
