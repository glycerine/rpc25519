package storesync

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	rpc "github.com/glycerine/rpc25519"
	"github.com/glycerine/vfs"
)

// TestStoreLockHelper runs in a second process. It tries to take the lock on
// the file named in the environment, as a second replica started on the same
// store directory would, and exits with 3 if somebody holds it.
func TestStoreLockHelper(t *testing.T) {
	path := os.Getenv("STORESYNC_TEST_STORE_LOCK")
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
	cmd.Env = append(os.Environ(), "STORESYNC_TEST_STORE_LOCK="+path)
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

// dataTree reads every file under dir but the lock files, by path relative
// to dir. The lock files are not even opened: a test that reads one drops
// the lock that the test's own process holds on it.
func dataTree(t *testing.T, dir string) map[string]string {
	t.Helper()
	got := map[string]string{}
	err := filepath.WalkDir(dir, func(path string, d os.DirEntry, err error) error {
		if err != nil || d.IsDir() || isLockFile(path) {
			return err
		}
		rel, err := filepath.Rel(dir, path)
		if err != nil {
			return err
		}
		b, err := os.ReadFile(path)
		got[rel] = string(b)
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	return got
}

// A member gives its store directory while it holds the locks on the lock
// files inside it: its own, and YogaDB's when its database is open. Those
// are fcntl locks, and a process loses one the moment it closes any
// descriptor for the file, which reading the file for a push does. So the
// lock files are not pushed. The member still holds them afterwards, against
// any other process, and the node that was given the directory has no lock
// file of the giver's.
func TestPushStoreLeavesLockFilesWithTheirHolder(t *testing.T) {
	g, c := startNode(t, "giver"), startNode(t, "joiner")
	fill(t, g.dir, 2, 64<<10, 7)
	write(t, filepath.Join(g.dir, "FLEXDB.SNAPSHOT.STATE"), "not a lock file: it is pushed")
	write(t, filepath.Join(g.dir, "sub", "inner.db"), "in a directory of the store")
	locks := []string{"store.lock", "FLEXDB.LOCK", filepath.Join("sub", "inner.Lock")}
	for _, name := range locks {
		lock, err := vfs.Default.Lock(filepath.Join(g.dir, name))
		if err != nil {
			t.Fatal(err)
		}
		defer lock.Close()
		if !heldAgainstOtherProcesses(t, filepath.Join(g.dir, name)) {
			t.Fatalf("setup: a second process could take the lock on %s", name)
		}
	}
	want := dataTree(t, g.dir)
	if len(want) != 4 {
		t.Fatalf("setup: the giver's store holds %d files that are not lock files", len(want))
	}

	// The node that is given the directory has a store of its own, with its
	// own lock file, which it has let go of for the take.
	fill(t, c.dir, 1, 8<<10, 8)
	write(t, filepath.Join(c.dir, "store.lock"), "")
	own, err := os.Stat(filepath.Join(c.dir, "store.lock"))
	if err != nil {
		t.Fatal(err)
	}
	staging, err := Stage(c.dir)
	if err != nil {
		t.Fatal(err)
	}
	defer Discard(staging)
	var gate Gate
	service := names.Sync + "take-" + rpc.NewCallID("")
	if err := Listen(c.srv, service, &gate); err != nil {
		t.Fatal(err)
	}
	gate.Expect(names.Sync + g.id)
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	sent, err := PushStore(ctx, g.srv, "srv_"+g.id, names.Sync+g.id, service, c.addr, g.dir, staging)
	gate.Expect("")
	if err != nil || sent < 2*64<<10 {
		t.Fatalf("push of the store: %d bytes, %v", sent, err)
	}

	// The giver holds every one of its locks, and nothing is left beside
	// its store.
	for _, name := range locks {
		if !heldAgainstOtherProcesses(t, filepath.Join(g.dir, name)) {
			t.Fatalf("after pushing its store the giver no longer holds the lock on %s", name)
		}
	}
	if left := beside(g.dir); len(left) != 0 {
		t.Fatalf("left beside the giver's store: %v", left)
	}

	// What arrived is the giver's store without its lock files.
	if err := sameTree(want, dataTree(t, staging)); err != nil {
		t.Fatalf("what was pushed is not the giver's store: %v", err)
	}
	for _, name := range []string{"FLEXDB.LOCK", filepath.Join("sub", "inner.Lock")} {
		if _, err := os.Stat(filepath.Join(staging, name)); err == nil {
			t.Fatalf("the giver's lock file %s was pushed", name)
		}
	}
	// If the node's own lock file is still where it staged it, it is its
	// own: the same file, not one that the push wrote.
	if info, err := os.Stat(filepath.Join(staging, "store.lock")); err == nil && !os.SameFile(info, own) {
		t.Fatal("the giver's store.lock was pushed over the node's own")
	}

	for _, tc := range []struct {
		name string
		lock bool
	}{
		{"store.lock", true}, {"FLEXDB.LOCK", true}, {"inner.Lock", true}, {filepath.Join("sub", "x.LOCK"), true},
		{"FLEXDB.SNAPSHOT.STATE", false}, {"LARGE.VLOG", false}, {"lock", false}, {"lock.db", false}, {"unlock", false},
	} {
		if isLockFile(tc.name) != tc.lock {
			t.Fatalf("isLockFile(%q) = %v", tc.name, !tc.lock)
		}
	}
}
