package kvrepl

import (
	"bytes"
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/glycerine/rpc25519/tube"
	"github.com/glycerine/rpc25519/tube/dbclient"
)

func TestCommands(t *testing.T) {
	rec := func(s string, v uint64) *dbclient.Record { return &dbclient.Record{Val: []byte(s), Vtyp: v} }
	cases := []struct {
		line string
		op   dbclient.Op
	}{
		{"hello", dbclient.Op{Kind: "get", Key: "hello"}},
		{".quit", dbclient.Op{Kind: "get", Key: "quit"}},
		{`"help"`, dbclient.Op{Kind: "get", Key: "help"}},
		{`get ""`, dbclient.Op{Kind: "get"}},
		{"!cat milk", dbclient.Op{Kind: "put", Key: "cat", Value: rec("milk", 0)}},
		{`put "two words" "\x00\xff" 18446744073709551615`, dbclient.Op{Kind: "put", Key: "two words", Value: rec("\x00\xff", ^uint64(0))}},
		{"put e ''", dbclient.Op{Kind: "put", Key: "e", Value: rec("", 0)}},
		{"del a", dbclient.Op{Kind: "del", Key: "a"}},
		{"add n 258 9", dbclient.Op{Kind: "add", Key: "n", Value: rec("\x01\x02", 9)}},
		{"cas k old new", dbclient.Op{Kind: "cas", Key: "k", Expect: rec("old", 0), Value: rec("new", 0)}},
		{`cas k nil "nil" 0 7`, dbclient.Op{Kind: "cas", Key: "k", Value: rec("nil", 7)}},
		{`cas k "" nil 3 0`, dbclient.Op{Kind: "cas", Key: "k", Expect: rec("", 3)}},
	}
	for _, db := range []string{dbclient.Zeus, dbclient.Hermes} {
		for _, tc := range cases {
			t.Run(db+"/"+tc.line, func(t *testing.T) {
				c, err := parse(tc.line, db)
				if err != nil || !reflect.DeepEqual(c.req.Ops, []dbclient.Op{tc.op}) {
					t.Fatalf("%+v, %v; want %+v", c, err, tc.op)
				}
			})
		}
		for _, tc := range []struct {
			line string
			want dbclient.Scan
		}{
			{"ls", dbclient.Scan{KeysOnly: true}}, {"show", dbclient.Scan{KeysOnly: true}}, {",,", dbclient.Scan{KeysOnly: true}},
			{"+", dbclient.Scan{}}, {"-", dbclient.Scan{Descending: true}}, {"+ bg", dbclient.Scan{Start: "bg"}},
			{`- "a b" c`, dbclient.Scan{Start: "a b", End: "c", Descending: true}}, {"^ab", dbclient.Scan{Prefix: "ab"}}, {`prefix ""`, dbclient.Scan{}},
		} {
			c, err := parse(tc.line, db)
			if err != nil || c.req.Scan == nil || *c.req.Scan != tc.want {
				t.Errorf("%s %s: %+v %v", db, tc.line, c, err)
			}
		}
		for _, line := range []string{"get", "!", "!abc", "!a a b c", "bad extra", "cas a b", "cas a b c 4", "cas a b c -1 3", "put k b 18446744073709551616", "add k -2", "add k 2.3", "del x y", "ls a", "show table", "+ a b c", "prefix", "^", "help extra", `put k "unclosed`, `put k "x"z`, "use tab", "@table x y", "&10s x val", "newtable tab", "rmtable tab", "mv a b"} {
			if _, err := parse(line, db); err == nil {
				t.Errorf("%s accepted %q", db, line)
			}
		}
	}
	c, err := parse(`cashlc item "" 123 val 8 9`, dbclient.Hermes)
	if err != nil || c.req.Ops[0].Expect.Hlc != 123 || c.req.Ops[0].Expect.Vtyp != 8 || c.req.Ops[0].Value.Vtyp != 9 {
		t.Fatal(c, err)
	}
	for _, line := range []string{"cashlc x v -1 new", "cashlc x nil 1 new", "begin", "commit", "abort", "check x nil"} {
		if _, err := parse(line, dbclient.Hermes); err == nil {
			t.Fatal(line)
		}
	}
	if _, err := parse("cashlc x old 123 new", dbclient.Zeus); err == nil {
		t.Fatal("Zeus accepted cashlc")
	}
	c, err = parse("check x nil", dbclient.Zeus)
	if err != nil || c.req.Ops[0].Expect != nil {
		t.Fatal(c, err)
	}
}

func TestFormatHLC(t *testing.T) {
	record := &dbclient.Record{Key: "k", Val: []byte("v"), Vtyp: 7, Hlc: 1704067200123456700}
	want := `"k" = "v"  Vtyp=7 Hlc=1704067200123456700 (2024-01-01 00:00:00.123456700Z)`
	if got := format(record); got != want {
		t.Fatalf("got %q, want %q", got, want)
	}
}

func TestReplControl(t *testing.T) {
	for _, db := range []string{dbclient.Zeus, dbclient.Hermes} {
		for _, quit := range []string{"quit", "exit"} {
			var stdout, stderr bytes.Buffer
			exec := func(context.Context, dbclient.Request) (dbclient.Reply, error) {
				t.Fatal("unexpected database request")
				return dbclient.Reply{}, nil
			}
			if err := run(t.Context(), db, strings.NewReader("\nhelp\n"+quit+"\n!x unreachable"), &stdout, &stderr, false, exec); err != nil || !strings.Contains(stdout.String(), "cas key") {
				t.Fatal(err, stdout.String())
			}
		}
	}
	for _, tc := range []struct {
		input    string
		calls    int
		failed   bool
		contains string
	}{
		{"begin\nput a val\nget a\ncommit", 1, false, "committed"},
		{"begin\nput a val\nabort\nquit", 0, false, "discarded"},
		{"begin\nput a val\nquit", 0, false, "discarded"},
		{"begin\nput a val", 0, true, ""},
		{"abort\ncommit\n", 0, true, ""},
		{"begin\ncommit", 0, true, ""},
		{"begin\nbegin\ncommit", 0, true, ""},
		{"begin\nput a one\ninvalid extra\nput b two\ncommit", 0, true, ""},
		{"begin\nls\ncommit", 0, true, ""},
		{"get a", 1, false, "absent"},
	} {
		var out, diag bytes.Buffer
		calls := 0
		exec := func(ctx context.Context, q dbclient.Request) (dbclient.Reply, error) {
			calls++
			if tc.contains == "committed" && (len(q.Ops) != 2 || q.Ops[0].Kind != "put" || q.Ops[1].Kind != "get") {
				t.Fatal(q)
			}
			return dbclient.Reply{Applied: true, Values: make([]dbclient.Item, len(q.Ops))}, nil
		}
		err := run(t.Context(), dbclient.Zeus, strings.NewReader(tc.input), &out, &diag, false, exec)
		if (err != nil) != tc.failed || calls != tc.calls || !strings.Contains(out.String(), tc.contains) {
			t.Errorf("%q calls=%d output=%q diag=%q err=%v", tc.input, calls, out.String(), diag.String(), err)
		}
	}
	var out bytes.Buffer
	count := 0
	exec := func(context.Context, dbclient.Request) (dbclient.Reply, error) {
		count++
		return dbclient.Reply{}, dbclient.ErrDisconnected
	}
	err := run(t.Context(), dbclient.Hermes, strings.NewReader("add k 1\nadd k 1"), &out, &out, false, exec)
	if !errors.Is(err, dbclient.ErrDisconnected) || count != 1 {
		t.Fatal(err, count)
	}
}

func TestUsageAndArguments(t *testing.T) {
	for _, n := range []struct{ db, name string }{{dbclient.Zeus, "zup"}, {dbclient.Hermes, "hermup"}} {
		var out bytes.Buffer
		err := launch(t.Context(), n.db, n.name, []string{"-h"}, strings.NewReader(""), &out, &out, false)
		if err == nil || !strings.Contains(out.String(), "tup.default.config") {
			t.Fatal(n, out.String(), err)
		}
		if err := launch(t.Context(), n.db, n.name, []string{"a", "b"}, strings.NewReader(""), &out, &out, false); err == nil {
			t.Fatal("accepted extra config")
		}
	}
}

type interruptedInput struct{}

func (interruptedInput) Read(p []byte) (int, error) {
	return copy(p, "!k partial"), io.ErrUnexpectedEOF
}
func TestPartialInputErrorDoesNotWrite(t *testing.T) {
	var out bytes.Buffer
	err := run(t.Context(), dbclient.Zeus, interruptedInput{}, &out, &out, false, func(context.Context, dbclient.Request) (dbclient.Reply, error) {
		t.Fatal("processed an incomplete input line")
		return dbclient.Reply{}, nil
	})
	if !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatal(err)
	}
}

func TestClientConfigErrors(t *testing.T) {
	for name, database := range map[string]string{"zup": dbclient.Zeus, "hermup": dbclient.Hermes} {
		t.Setenv("XDG_CONFIG_HOME", t.TempDir())
		var out bytes.Buffer
		start := func(args ...string) error {
			return launch(t.Context(), database, name, args, strings.NewReader(""), &out, &out, false)
		}
		shared := filepath.Join(tube.GetConfigDir(), "tup.default.config")
		if err := start(); err == nil || !strings.Contains(err.Error(), shared) {
			t.Fatal(name, err)
		}
		// A second invocation reads the shared file created on first use.
		if err := os.WriteFile(shared, []byte("42"), 0600); err != nil {
			t.Fatal(err)
		}
		if err := start(); err == nil || !strings.Contains(err.Error(), shared) {
			t.Fatal(name, err)
		}
		path := filepath.Join(t.TempDir(), "bad.cfg")
		for _, input := range []string{"(tubeConfig ClusterID:", "42"} {
			if err := os.WriteFile(path, []byte(input), 0600); err != nil {
				t.Fatal(err)
			}
			if err := start(path); err == nil || !strings.Contains(err.Error(), path) {
				t.Fatal(input, err)
			}
		}
	}
}
