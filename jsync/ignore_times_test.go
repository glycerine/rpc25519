package jsync

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/glycerine/idem"
	rpc "github.com/glycerine/rpc25519"
)

// The quick check takes a file to be unchanged when its size and its
// modification time (to the second, for a directory) are the same on both
// sides. A file that is rewritten in place breaks that: a database's files
// keep their size, and two copies written in the same second look alike.
// IgnoreTimes compares the contents of every file instead.
//
// Here the two directories hold a file of the same name, size and time with
// different contents. A directory push leaves the taker's copy as it was;
// with IgnoreTimes it ends up equal to the giver's.
func TestIgnoreTimesComparesContentsOfSameSizeSameTimeFiles(t *testing.T) {
	stamp := time.Now().Add(-time.Hour).Truncate(time.Second)
	giverData := bytes.Repeat([]byte("giver has the current bytes. "), 4000)
	takerData := bytes.Repeat([]byte("taker has the stale bytes!!! "), 4000)
	if len(giverData) != len(takerData) {
		t.Fatal("setup: the two files must have the same size")
	}

	for _, ignoreTimes := range []bool{false, true} {
		base := t.TempDir()
		giverDir, takerDir := filepath.Join(base, "giver"), filepath.Join(base, "taker")
		for dir, data := range map[string][]byte{giverDir: giverData, takerDir: takerData} {
			if err := os.MkdirAll(dir, 0700); err != nil {
				t.Fatal(err)
			}
			path := filepath.Join(dir, "segment.db")
			if err := os.WriteFile(path, data, 0600); err != nil {
				t.Fatal(err)
			}
			if err := os.Chtimes(path, stamp, stamp); err != nil {
				t.Fatal(err)
			}
		}

		cfg := rpc.NewConfig()
		cfg.ServerAddr = "127.0.0.1:0"
		srv := rpc.NewServer("srv_ignore_times", cfg)
		serverAddr, err := srv.Start()
		if err != nil {
			t.Fatal(err)
		}
		jSyncSrv, err := NewJsyncServer(srv)
		if err != nil {
			t.Fatal(err)
		}
		cfg.ClientDialToHostPort = serverAddr.String()
		cli, err := rpc.NewClient("cli_ignore_times", cfg)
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
			GiverPath: giverDir, TakerPath: takerDir, GiverIsDir: true, TakerIsDir: true, RemoteTakes: true,
			IgnoreTimes:             ignoreTimes,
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
				t.Fatal("directory push did not finish")
			}
		}
		if req.Errs != "" {
			t.Fatalf("IgnoreTimes=%v: %v", ignoreTimes, req.Errs)
		}
		got, err := os.ReadFile(filepath.Join(takerDir, "segment.db"))
		if err != nil {
			t.Fatal(err)
		}
		jSyncCli.Close()
		cli.Close()
		jSyncSrv.Close()
		srv.Close()

		switch {
		case ignoreTimes && !bytes.Equal(got, giverData):
			t.Fatalf("with IgnoreTimes the taker's file still differs from the giver's")
		case !ignoreTimes && !bytes.Equal(got, takerData):
			t.Fatalf("setup: the quick check was expected to leave the taker's file alone")
		}
	}
}
