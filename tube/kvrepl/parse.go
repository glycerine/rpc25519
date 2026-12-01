// Package kvrepl implements the common interactive commands for zup and hermup.
package kvrepl

import (
	"errors"
	"fmt"
	"math/big"
	"strconv"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/glycerine/rpc25519/tube"
	"github.com/glycerine/rpc25519/tube/dbclient"
)

const commonHelp = `key | .key | get key              read a record
!key value [type] | put key value [type]
del key                           delete a record
cas key old new [oldType newType]  compare bytes and type, then swap
add key unsignedDecimal [type]    add a big-endian unsigned integer
ls | ,, | show                    list keys
+ [start [end]] | - [start [end]]  scan ascending or descending, start inclusive and end exclusive
^prefix | prefix prefix           scan records whose keys start with prefix
help | quit | exit

Types are uint64 and default to 0. In CAS, bare nil means absence or deletion.
Use "" for empty bytes and "nil" for the literal word. Double-quoted keys
and values accept Go escapes, including \x00 and \xff.
`

func help(db string) string {
	if db == dbclient.Zeus {
		return commonHelp + "\nbegin | commit | abort            queue operations in one atomic transaction\ncheck key expected [type]          test a predicate, bare nil means absent\n"
	}
	return commonHelp + "\ncashlc key old hlc new [oldType newType]   also match the exact decimal HLC\n"
}

// Keep the quoted bit to distinguish literal "nil" from a missing record.
type token struct {
	text   string
	quoted bool
}

func words(line string) ([]token, error) {
	var out []token
	for {
		line = strings.TrimLeftFunc(line, unicode.IsSpace)
		if len(line) == 0 {
			return out, nil
		}
		if line[0] == '"' {
			q, err := strconv.QuotedPrefix(line)
			if err != nil {
				return nil, err
			}
			val, err := strconv.Unquote(q)
			if err != nil {
				return nil, err
			}
			line = line[len(q):]
			if len(line) > 0 {
				r, _ := utf8.DecodeRuneInString(line)
				if !unicode.IsSpace(r) {
					return nil, errors.New("expected space after quoted argument")
				}
			}
			out = append(out, token{val, true})
		} else {
			i := strings.IndexFunc(line, unicode.IsSpace)
			if i < 0 {
				i = len(line)
			}
			w := line[:i]
			line = line[i:]
			// tup accepts two single quotes as an empty value.
			if w == "''" {
				out = append(out, token{"", true})
			} else {
				out = append(out, token{text: w})
			}
		}
	}
}

type command struct {
	local string
	req   dbclient.Request
}

func parse(line, db string) (command, error) {
	a, err := words(line)
	if err != nil || len(a) == 0 {
		return command{}, err
	}
	first := a[0]
	kind := first.text
	if first.quoted {
		kind = "get"
	} else {
		switch {
		case kind == ",,":
			kind = "ls"
			a = a[1:]
		case strings.HasPrefix(kind, "!"):
			kind = "put"
			a[0].text = first.text[1:]
		case strings.HasPrefix(kind, "."):
			kind = "get"
			a[0].text = first.text[1:]
		case strings.HasPrefix(kind, "^"):
			kind = "prefix"
			a[0].text = first.text[1:]
		default:
			switch kind {
			case "help", "quit", "exit", "begin", "commit", "abort", "get", "put", "del", "add", "cas", "cashlc", "check", "ls", "show", "+", "-", "prefix":
				a = a[1:]
			case "use", "mv", "newtable", "rmtable":
				return command{}, errors.New("this database has a single keyspace")
			default:
				if strings.ContainsAny(first.text[:1], "@,&+-") {
					return command{}, errors.New("this database has a single keyspace and no per-key leases")
				}
				kind = "get"
			}
		}
	}
	bad := func() (command, error) { return command{}, fmt.Errorf("invalid arguments for %s (see help)", kind) }
	local := func() (command, error) {
		if len(a) != 0 {
			return bad()
		}
		return command{local: kind}, nil
	}
	switch kind {
	case "help", "quit", "exit":
		return local()
	case "begin", "commit", "abort":
		if db != dbclient.Zeus {
			return command{}, errors.New("transactions require zup")
		}
		return local()
	case "ls", "show", "prefix", "+", "-":
		scan := &dbclient.Scan{}
		switch kind {
		case "ls", "show":
			if len(a) != 0 {
				return bad()
			}
			scan.KeysOnly = true
		case "prefix":
			if len(a) != 1 || a[0].text == "" && !a[0].quoted {
				return bad()
			}
			scan.Prefix = a[0].text
		default:
			if len(a) > 2 {
				return bad()
			}
			if len(a) > 0 {
				scan.Start = a[0].text
			}
			if len(a) > 1 {
				scan.End = a[1].text
			}
			scan.Descending = kind == "-"
		}
		return command{req: dbclient.Request{Scan: scan}}, nil
	}
	if len(a) == 0 {
		return bad()
	}
	if a[0].text == "" && !a[0].quoted {
		return bad()
	}
	op := dbclient.Op{Kind: kind, Key: a[0].text}
	args := a[1:]
	var typ, newType uint64
	parseType := func(t token) (uint64, error) { return strconv.ParseUint(t.text, 10, 64) }
	record := func(t token, vtyp uint64, nullable bool) *dbclient.Record {
		if nullable && t.text == "nil" && !t.quoted {
			return nil
		}
		return &dbclient.Record{Val: []byte(t.text), Vtyp: vtyp}
	}
	switch kind {
	case "get", "del":
		if len(args) != 0 {
			return bad()
		}
	case "put", "add", "check":
		if len(args) < 1 || len(args) > 2 {
			return bad()
		}
		if len(args) == 2 {
			typ, err = parseType(args[1])
			if err != nil {
				return command{}, err
			}
		}
		if kind == "check" {
			op.Expect = record(args[0], typ, true)
		} else {
			op.Value = record(args[0], typ, false)
			if kind == "add" {
				n, ok := new(big.Int).SetString(args[0].text, 10)
				if !ok || n.Sign() < 0 {
					return command{}, errors.New("add expects an unsigned decimal integer")
				}
				op.Value.Val = n.Bytes()
			}
		}
	case "cas", "cashlc":
		count := 2
		if kind == "cashlc" {
			count = 3
		}
		if len(args) != count && len(args) != count+2 {
			return bad()
		}
		if len(args) > count {
			typ, err = parseType(args[count])
			if err != nil {
				return command{}, err
			}
			newType, err = parseType(args[count+1])
			if err != nil {
				return command{}, err
			}
		}
		op.Expect = record(args[0], typ, true)
		op.Value = record(args[count-1], newType, true)
		if kind == "cashlc" {
			version, err := strconv.ParseInt(args[1].text, 10, 64)
			if err != nil || version < 0 || op.Expect == nil && version != 0 {
				return command{}, errors.New("expected a nonnegative decimal HLC (0 for absence)")
			}
			if op.Expect != nil {
				op.Expect.Hlc = tube.HLC(version)
			}
		}
	default:
		return bad()
	}
	q := dbclient.Request{Ops: []dbclient.Op{op}}
	return command{req: q}, q.Validate(db)
}
