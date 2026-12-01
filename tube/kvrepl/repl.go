package kvrepl

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"

	"github.com/glycerine/rpc25519/tube/dbclient"
)

type shell struct {
	database string
	execute  dbclient.Execute
	out      io.Writer
	tainted  bool
	pending  []dbclient.Op // nil when outside a transaction
}

func (s *shell) line(ctx context.Context, line string) (quit bool, err error) {
	c, err := parse(line, s.database)
	if err != nil {
		return false, err
	}
	switch c.local {
	case "quit", "exit":
		if s.pending != nil {
			fmt.Fprintln(s.out, "transaction discarded")
		}
		return true, nil
	case "help":
		fmt.Fprint(s.out, help(s.database))
		return false, nil
	case "begin":
		if s.pending != nil {
			return false, errors.New("already in a transaction")
		}
		s.tainted = false
		s.pending = []dbclient.Op{}
		fmt.Fprintln(s.out, "transaction started")
		return false, nil
	case "abort":
		if s.pending == nil {
			return false, errors.New("no transaction open")
		}
		s.pending = nil
		fmt.Fprintln(s.out, "transaction discarded")
		return false, nil
	case "commit":
		if s.pending == nil {
			return false, errors.New("no transaction open")
		}
		c.req.Ops = s.pending
		s.pending = nil
		if s.tainted {
			return false, errors.New("transaction discarded after an earlier command error")
		}
		if len(c.req.Ops) == 0 {
			return false, errors.New("empty transaction")
		}
	default:
		if len(c.req.Ops) == 0 && c.req.Scan == nil {
			return false, nil
		}
		if s.pending != nil {
			if c.req.Scan != nil {
				return false, errors.New("scans must run outside a transaction")
			}
			s.pending = append(s.pending, c.req.Ops...)
			return false, nil
		}
	}
	rep, err := s.execute(ctx, c.req)
	if err != nil {
		return false, err
	}
	if scan := c.req.Scan; scan != nil {
		for _, row := range rep.Values {
			if scan.KeysOnly {
				fmt.Fprintf(s.out, "%q\n", row.Record.Key)
			} else {
				fmt.Fprintln(s.out, format(row.Record))
			}
		}
		fmt.Fprintf(s.out, "(%d keys)\n", len(rep.Values))
		return false, nil
	}
	if !rep.Applied {
		fmt.Fprintln(s.out, "rejected")
	} else if c.local == "commit" {
		fmt.Fprintln(s.out, "committed")
	} else {
		switch c.req.Ops[0].Kind {
		case "cas", "cashlc", "check":
			fmt.Fprintln(s.out, "accepted")
		}
	}
	for i, row := range rep.Values {
		op := c.req.Ops[i]
		if op.Kind == "get" {
			fmt.Fprintln(s.out, format(row.Record))
		} else {
			fmt.Fprintf(s.out, "%s %q previous %s\n", op.Kind, op.Key, format(row.Record))
		}
	}
	return false, nil
}

const rfc3339NanoTz0 = "2006-01-02T15:04:05.000000000Z07:00"

func format(v *dbclient.Record) string {
	if v == nil {
		return "absent"
	}
	timestamp := v.Hlc.ToTime().UTC().Format(rfc3339NanoTz0)
	return fmt.Sprintf("%s = %s  Vtyp=%d Hlc=%d (%s)", strconv.Quote(v.Key), strconv.Quote(string(v.Val)), v.Vtyp, v.Hlc, timestamp)
}

func run(ctx context.Context, database string, in io.Reader, out, diagnostics io.Writer, interactive bool, execute dbclient.Execute) error {
	s := shell{database: database, out: out, execute: execute}
	reader := bufio.NewReader(in)
	if interactive {
		fmt.Fprint(out, help(database))
	}
	var failed bool
	for {
		if interactive {
			prompt := database
			if s.pending != nil {
				prompt += " tx"
			}
			fmt.Fprint(out, prompt+"> ")
		}
		line, readErr := reader.ReadString('\n')
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if readErr != nil && readErr != io.EOF {
			return readErr
		}
		quit, err := s.line(ctx, strings.TrimSuffix(line, "\n"))
		if err != nil {
			if errors.Is(err, dbclient.ErrDisconnected) {
				return err
			}
			fmt.Fprintln(diagnostics, "error:", err)
			failed = true
			// A typo inside a batch must not turn a subsequent commit into a partial write.
			if s.pending != nil {
				s.tainted = true
			}
		}
		if quit || readErr == io.EOF {
			if !quit && s.pending != nil {
				return errors.New("end of input with an uncommitted transaction (discarded)")
			}
			if failed && !interactive {
				return errors.New("one or more commands failed")
			}
			return nil
		}
	}
}
