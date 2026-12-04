package jsync

import (
	"context"
	"os"
	"path/filepath"
	"sort"
	"testing"
	"time"

	"github.com/glycerine/idem"
	rpc "github.com/glycerine/rpc25519"
)

func TestPathIgnorerMatching(t *testing.T) {
	pi, err := newPathIgnorer("")
	if err != nil || pi != nil {
		t.Fatalf("empty regex should give a nil ignorer, got %v, %v", pi, err)
	}
	if pi.ignored("LOCK") {
		t.Fatal("nil ignorer must ignore nothing")
	}

	if _, err := newPathIgnorer("(unclosed"); err == nil {
		t.Fatal("expected error for invalid regex")
	}

	pi, err = newPathIgnorer(`(^|/)LOCK$|\.lock$|^skipdir$`)
	if err != nil {
		t.Fatal(err)
	}
	cases := map[string]bool{
		"":                         false,
		".":                        false,
		"LOCK":                     true,
		"db/LOCK":                  true,
		"db/NOTLOCK":               false,
		"LOCKfile":                 false,
		"a/b/c.lock":               true,
		"a/b/c.lock.txt":           false,
		"skipdir":                  true,
		"skipdir/x":                true, // under an ignored directory
		"skipdir/y/z.dat":          true,
		"other/skipdir/x":          false, // ^skipdir$ anchors at the top
		"data/segment.0001":        false,
		"./LOCK":                   true,
		filepath.Join("d", "LOCK"): true,
	}
	for path, want := range cases {
		if got := pi.ignored(path); got != want {
			t.Errorf("ignored(%q) = %v, want %v", path, got, want)
		}
	}
}

// makeIgnoreTree builds a small tree with lock files and an
// ignored directory in it.
func makeIgnoreTree(t *testing.T, root string) {
	t.Helper()
	files := map[string]string{
		"data.db":          "data",
		"LOCK":             "locked by pid 1",
		"sub/more.db":      "more",
		"sub/LOCK":         "locked too",
		"sub/keep.lockish": "not a lock",
		"tmpcache/a":       "a",
		"tmpcache/deep/b":  "b",
	}
	for p, body := range files {
		full := filepath.Join(root, p)
		if err := os.MkdirAll(filepath.Dir(full), 0700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(full, []byte(body), 0600); err != nil {
			t.Fatal(err)
		}
	}
}

func scanPaths(t *testing.T, root, regex string) []string {
	t.Helper()
	halt, pofCh, sumCh, err := ScanDirTreeOnePass(context.Background(), root, regex)
	if err != nil {
		t.Fatal(err)
	}
	defer halt.ReqStop.Close()
	sum := <-sumCh
	var paths []string
	for {
		select {
		case pof := <-pofCh:
			for _, f := range pof.Pack {
				paths = append(paths, f.Path)
			}
			if pof.IsLast {
				if int64(len(paths)) != sum.NumFiles {
					t.Fatalf("summary says %v entries, got %v", sum.NumFiles, len(paths))
				}
				sort.Strings(paths)
				return paths
			}
		case <-time.After(time.Minute):
			t.Fatal("scan did not finish")
		}
	}
}

func contains(ss []string, s string) bool {
	for _, x := range ss {
		if x == s {
			return true
		}
	}
	return false
}

func TestScanDirTreeOnePassIgnoresMatchingPaths(t *testing.T) {
	root := t.TempDir()
	makeIgnoreTree(t, root)

	// empty regex: no filtering.
	all := scanPaths(t, root, "")
	for _, p := range []string{"LOCK", "sub/LOCK", "tmpcache/a", "tmpcache/deep/b", "tmpcache"} {
		if !contains(all, p) {
			t.Fatalf("with no regex, expected %q in scan; got %v", p, all)
		}
	}

	got := scanPaths(t, root, `(^|/)LOCK$|^tmpcache$`)
	for _, p := range []string{"LOCK", "sub/LOCK", "tmpcache", "tmpcache/a", "tmpcache/deep", "tmpcache/deep/b"} {
		if contains(got, p) {
			t.Fatalf("expected %q to be ignored; got %v", p, got)
		}
	}
	for _, p := range []string{"data.db", "sub/more.db", "sub/keep.lockish", "sub"} {
		if !contains(got, p) {
			t.Fatalf("expected %q to be kept; got %v", p, got)
		}
	}

	if _, _, _, err := ScanDirTreeOnePass(context.Background(), root, "(bad"); err == nil {
		t.Fatal("expected an error for an invalid regex")
	}
}

// End to end: a directory sync, push and pull, with
// GiverIgnorePathsRegex set does not copy the giver's LOCK
// files, and does not delete the taker's own.
func TestGiverIgnorePathsRegexDirSync(t *testing.T) {
	for _, remoteTakes := range []bool{true, false} {
		base := t.TempDir()
		giverDir, takerDir := filepath.Join(base, "giver"), filepath.Join(base, "taker")
		makeIgnoreTree(t, giverDir)

		// the taker has its own lock file, and a stale file
		// that should still be deleted.
		if err := os.MkdirAll(takerDir, 0700); err != nil {
			t.Fatal(err)
		}
		takerLock := filepath.Join(takerDir, "LOCK")
		if err := os.WriteFile(takerLock, []byte("taker's own lock"), 0600); err != nil {
			t.Fatal(err)
		}
		stale := filepath.Join(takerDir, "stale.db")
		if err := os.WriteFile(stale, []byte("stale"), 0600); err != nil {
			t.Fatal(err)
		}

		cfg := rpc.NewConfig()
		cfg.ServerAddr = "127.0.0.1:0"
		srv := rpc.NewServer("srv_ignore_regex", cfg)
		serverAddr, err := srv.Start()
		if err != nil {
			t.Fatal(err)
		}
		jSyncSrv, err := NewJsyncServer(srv)
		if err != nil {
			t.Fatal(err)
		}
		cfg.ClientDialToHostPort = serverAddr.String()
		cli, err := rpc.NewClient("cli_ignore_regex", cfg)
		if err != nil {
			t.Fatal(err)
		}
		if err := cli.Start(); err != nil {
			t.Fatal(err)
		}
		jSyncCli, err := NewJsyncClient(cli)
		if err != nil {
			t.Fatal(err)
		}

		req := &RequestToSyncPath{
			GiverPath: giverDir, TakerPath: takerDir, GiverIsDir: true, TakerIsDir: true,
			RemoteTakes:             remoteTakes,
			TakerExistsLocal:        !remoteTakes,
			GiverIgnorePathsRegex:   `(^|/)LOCK$|^tmpcache$`,
			Done:                    idem.NewIdemCloseChan(),
			ToRemotePeerServiceName: "jsync_server",
			ToRemoteNetAddr:         cli.RemoteAddr(),
			SyncFromHostname:        rpc.Hostname,
			SyncFromHostCID:         rpc.HostCID,
			GiverDirAbs:             base,
			UpdateProgress:          make(chan *ProgressUpdate, 100),
		}
		jSyncCli.reqs <- req
	wait:
		for {
			select {
			case <-req.UpdateProgress:
			case <-req.Done.Chan:
				break wait
			case <-time.After(time.Minute):
				t.Fatal("directory sync did not finish")
			}
		}
		jSyncCli.Close()
		cli.Close()
		jSyncSrv.Close()
		srv.Close()

		if req.Errs != "" {
			t.Fatalf("remoteTakes=%v: %v", remoteTakes, req.Errs)
		}

		for _, p := range []string{"data.db", "sub/more.db", "sub/keep.lockish"} {
			if !fileExists(filepath.Join(takerDir, p)) {
				t.Fatalf("remoteTakes=%v: expected %q to be synced", remoteTakes, p)
			}
		}
		for _, p := range []string{"sub/LOCK", "tmpcache"} {
			if _, err := os.Stat(filepath.Join(takerDir, p)); err == nil {
				t.Fatalf("remoteTakes=%v: ignored %q was copied to the taker", remoteTakes, p)
			}
		}
		got, err := os.ReadFile(takerLock)
		if err != nil {
			t.Fatalf("remoteTakes=%v: taker's own LOCK was removed: %v", remoteTakes, err)
		}
		if string(got) != "taker's own lock" {
			t.Fatalf("remoteTakes=%v: taker's LOCK was overwritten with %q", remoteTakes, got)
		}
		if fileExists(stale) {
			t.Fatalf("remoteTakes=%v: taker-only stale.db should have been deleted", remoteTakes)
		}
	}
}
