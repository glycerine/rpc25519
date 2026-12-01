package storesync

import (
	"os"
	"path/filepath"
	"testing"
)

func write(t *testing.T, path, data string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte(data), 0600); err != nil {
		t.Fatal(err)
	}
}

func read(t *testing.T, path string) string {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

// A push rewrites a staging directory, never the store. The store changes
// only at Commit, and a push that is given up leaves it as it was.
func TestStagingKeepsThePushOutOfTheStore(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "store")
	write(t, filepath.Join(dir, "a.db"), "old a")
	write(t, filepath.Join(dir, "sub", "b.db"), "old b")

	staging, err := Stage(dir)
	if err != nil {
		t.Fatal(err)
	}
	if read(t, filepath.Join(staging, "a.db")) != "old a" || read(t, filepath.Join(staging, "sub", "b.db")) != "old b" {
		t.Fatal("the staging directory does not start as the store")
	}
	// What a push does: new files renamed into place.
	replace := func(path, data string) {
		write(t, path+".new", data)
		if err := os.Rename(path+".new", path); err != nil {
			t.Fatal(err)
		}
	}
	replace(filepath.Join(staging, "a.db"), "new a")
	write(t, filepath.Join(staging, "c.db"), "new c")
	if read(t, filepath.Join(dir, "a.db")) != "old a" {
		t.Fatal("a push into the staging directory changed the store")
	}
	if _, err := os.Stat(filepath.Join(dir, "c.db")); err == nil {
		t.Fatal("a push into the staging directory added a file to the store")
	}

	// Given up: the store is untouched and nothing is left beside it.
	Discard(staging)
	if read(t, filepath.Join(dir, "a.db")) != "old a" {
		t.Fatal("discarding changed the store")
	}

	// Completed: the store becomes what was pushed.
	staging, err = Stage(dir)
	if err != nil {
		t.Fatal(err)
	}
	replace(filepath.Join(staging, "a.db"), "new a")
	if err := os.Remove(filepath.Join(staging, "sub", "b.db")); err != nil {
		t.Fatal(err)
	}
	if err := Commit(dir, staging); err != nil {
		t.Fatal(err)
	}
	if read(t, filepath.Join(dir, "a.db")) != "new a" {
		t.Fatal("the committed store is not what was pushed")
	}
	if _, err := os.Stat(filepath.Join(dir, "sub", "b.db")); err == nil {
		t.Fatal("a file the giver does not have survived the commit")
	}
	if left, _ := filepath.Glob(dir + ".*"); len(left) != 0 {
		t.Fatalf("left beside the store: %v", left)
	}
}

// A process can stop at any point. The next one finds a store at the path.
func TestCleanRecoversFromAnInterruptedTake(t *testing.T) {
	base := t.TempDir()
	dir := filepath.Join(base, "store")
	write(t, filepath.Join(dir, "a.db"), "old a")

	// Stopped while a push was in progress.
	if _, err := Stage(dir); err != nil {
		t.Fatal(err)
	}
	if err := Clean(dir); err != nil {
		t.Fatal(err)
	}
	if left, _ := filepath.Glob(dir + ".*"); len(left) != 0 || read(t, filepath.Join(dir, "a.db")) != "old a" {
		t.Fatalf("after a stop during a push: %v", left)
	}

	// Stopped in the middle of Commit: the store has been moved aside and
	// the staging directory not yet moved in.
	staging, err := Stage(dir)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(dir, dir+previousMark+"x"); err != nil {
		t.Fatal(err)
	}
	if err := Clean(dir); err != nil {
		t.Fatal(err)
	}
	if read(t, filepath.Join(dir, "a.db")) != "old a" {
		t.Fatal("the previous store was not put back")
	}
	if _, err := os.Stat(staging); err == nil {
		t.Fatal("the staging directory was left behind")
	}
	// Nothing to clean, and no store yet, is fine.
	if err := Clean(filepath.Join(base, "never")); err != nil {
		t.Fatal(err)
	}
}
