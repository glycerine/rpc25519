//go:build synctest

package kvrepl

import (
	"bytes"
	"context"
	"fmt"
	"strconv"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/glycerine/rpc25519/tube"
	"github.com/glycerine/rpc25519/tube/dbclient"
	"github.com/glycerine/rpc25519/tube/hermes"
	"github.com/glycerine/rpc25519/tube/zeusdb"
)

// Exercise the same parser, circuit handler, membership grants, and data
// service as the command binaries. No mock interprets database operations.
func TestRunningDatabases(t *testing.T) {
	for _, db := range []string{dbclient.Zeus, dbclient.Hermes} {
		t.Run(db, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				clus, _, _, _ := tube.SetupTestClusterWithCustomConfig(nil, t, 3, 0, 819)
				defer clus.Close()
				cfg := *clus.Cfg
				cfg.MyName = "data-node"
				cfg.PeerServiceName = tube.TUBE_CLIENT
				cfg.ClockDriftBound = 500 * time.Millisecond
				m := tube.NewRMember(db, &cfg)
				m.TestingAmCzarCh = nil
				m.Start()
				<-m.Ready.Chan
				ctx, cancel := context.WithCancel(t.Context())
				var svc interface{ Run(context.Context) error }
				var err error
				if db == dbclient.Zeus {
					svc, err = zeusdb.Attach(ctx, m, zeusdb.ConfigZeus{Retry: 100 * time.Millisecond})
				} else {
					svc, err = hermes.Attach(ctx, m, hermes.ConfigHermes{Retry: 100 * time.Millisecond})
				}
				if err != nil {
					t.Fatal(err)
				}
				done := make(chan error, 1)
				go func() { done <- svc.Run(ctx) }()
				defer func() { cancel(); m.Czar.Halt.RequestStop(); <-done; <-m.Czar.Halt.Done.Chan }()
				time.Sleep(2 * time.Second)
				addr := m.TubeClient().GetMyPeerDetail().URL
				client, err := dbclient.Dial(ctx, cfg.RpcCfg, db, addr)
				if err != nil {
					t.Fatal(err)
				}
				defer client.Close()
				var stdout bytes.Buffer
				shell := shell{database: db, out: &stdout, execute: client.Execute}
				line := func(cmd string) string {
					t.Helper()
					stdout.Reset()
					if _, err := shell.line(ctx, cmd); err != nil {
						t.Fatalf("%s: %v", cmd, err)
					}
					return stdout.String()
				}
				contains := func(cmd, want string) {
					t.Helper()
					got := line(cmd)
					if !strings.Contains(got, want) {
						t.Fatalf("%s: %q, want %q", cmd, got, want)
					}
				}
				contains("get missing", "absent")
				contains(`put "k space" "\x00\xff" 3`, "previous absent")
				contains(`get "k space"`, `"k space" = "\x00\xff"  Vtyp=3 Hlc=`)
				contains("!apple '' 7", "previous absent")
				contains(".apple", `"apple" = ""  Vtyp=7 Hlc=`)
				contains(`cas apple "" bad 6 1`, "rejected")
				contains(`cas apple "" ripe 7 9`, "previous")
				contains("apple", `"ripe"  Vtyp=9`)
				contains("cas pear nil fresh 0 1", "previous absent")
				contains("add counter 257 4", "previous absent")
				contains("add counter 1 4", `"\x01\x01"  Vtyp=4`)
				contains("counter", `"\x01\x02"  Vtyp=4`)
				for _, cmd := range []string{"ls", ",,", "show"} {
					got := line(cmd)
					if got != "\"apple\"\n\"counter\"\n\"k space\"\n\"pear\"\n(4 keys)\n" {
						t.Fatal(cmd, got)
					}
				}
				for _, tc := range []struct{ cmd, first, second string }{{"+ apple d", "apple", "counter"}, {"- apple d", "counter", "apple"}} {
					rows := strings.Split(line(tc.cmd), "\n")
					if len(rows) != 4 || !strings.HasPrefix(rows[0], strconv.Quote(tc.first)) || !strings.HasPrefix(rows[1], strconv.Quote(tc.second)) || rows[2] != "(2 keys)" {
						t.Fatal(tc, rows)
					}
				}
				for _, cmd := range []string{"^ap", "prefix ap"} {
					contains(cmd, `"apple" = "ripe"`)
					contains(cmd, "(1 keys)")
				}
				if db == dbclient.Hermes {
					current := line("apple")
					_, version, _ := strings.Cut(current, "Hlc=")
					clock, _, ok := strings.Cut(version, " ")
					if !ok {
						t.Fatal(current)
					}
					contains("cashlc apple ripe 0 wrong 9 0", "rejected")
					contains("cashlc apple ripe "+clock+" new 9 10", "previous")
					contains("apple", `"new"  Vtyp=10`)
				} else {
					line("begin")
					line("!apple green 11")
					line("!pear yellow 5")
					line("get pear")
					contains("commit", "committed")
					contains("pear", `"yellow"  Vtyp=5`)
					line("begin")
					line("!pear lost")
					line("check apple green 12")
					contains("commit", "rejected")
					contains("pear", `"yellow"  Vtyp=5`)
					line("begin")
					line("del pear")
					line("abort")
					contains("pear", `"yellow"`)
					line("begin")
					line("check apple green 11")
					line("cas pear yellow ripe 5 6")
					contains("commit", "committed")
					contains("pear", `"ripe"  Vtyp=6`)
				}
				contains("del apple", "previous")
				contains("apple", "absent")
				contains("cas counter \"\\x01\\x02\" nil 4 0", "previous")
				contains("counter", "absent")
				// A newly opened client observes the first one's updates. It never
				// attaches a new membership participant or creates its own data store.
				other, err := dbclient.Dial(ctx, cfg.RpcCfg, db, addr)
				if err != nil {
					t.Fatal(err)
				}
				defer other.Close()
				shell.execute = other.Execute
				contains("pear", "Vtyp=")
				// A scan result larger than one rpc25519 fragment must arrive complete.
				payload := strings.Repeat("a", 420000)
				for i := 0; i < 3; i++ {
					contains(fmt.Sprintf("!large%d %s", i, payload), "previous absent")
				}
				big := line("^large")
				if strings.Count(big, payload) != 3 || !strings.HasSuffix(big, "(3 keys)\n") {
					t.Fatalf("truncated scan (%d bytes)", len(big))
				}
			})
		})
	}
}
