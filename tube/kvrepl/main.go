package kvrepl

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/url"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"
	"time"

	"github.com/glycerine/rpc25519/tube"
	"github.com/glycerine/rpc25519/tube/dbclient"
	"golang.org/x/term"
)

// discover reads only the RMember directory. Database commands go directly to
// a data node over their own circuit. This temporary Tube client never joins
// the data roster and uses an in-memory store.
func discover(ctx context.Context, cfg *tube.TubeConfig, database string) ([]string, error) {
	lookup := *cfg
	lookup.NoDisk = true
	lookup.RpcCfg = cfg.RpcCfg.Clone()
	node := tube.NewTubeNode(lookup.MyName, &lookup)
	if err := node.InitAndStart(); err != nil {
		return nil, err
	}
	defer node.Close()
	ctx, cancel := context.WithTimeout(ctx, 8*time.Second)
	defer cancel()
	_, _, _, leader, _, err := node.HelperFindLeader(ctx, &lookup, "", false, tube.KEEP_CKT_ONLY_IF_LEADER)
	if err != nil {
		return nil, err
	}
	if !leader {
		return nil, errors.New("no Tube leader for membership discovery")
	}
	t, err := node.Read(ctx, tube.Key(database), "czar", 0, nil)
	if err != nil {
		return nil, fmt.Errorf("reading %s membership: %w", database, err)
	}
	var members tube.ReliableMembershipList
	if t.Vtype != tube.ReliableMembershipListType {
		return nil, errors.New("unexpected Tube membership value")
	}
	if _, err = members.UnmarshalMsg(t.Val); err != nil {
		return nil, err
	}
	var addresses []string
	add := func(d *tube.PeerDetailPlus) {
		if d == nil || d.Det == nil {
			return
		}
		u, err := url.Parse(d.Det.URL)
		if err == nil && u.Host != "" {
			addresses = append(addresses, u.Scheme+"://"+u.Host)
		}
	}
	add(members.CzarDet)
	if members.PeerNames != nil {
		for _, d := range members.PeerNames.All() {
			add(d)
		}
	}
	if len(addresses) == 0 {
		return nil, fmt.Errorf("no %s nodes advertised in Tube", database)
	}
	return addresses, nil
}

func Main(database, name string) int {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	stopInput := context.AfterFunc(ctx, func() { os.Stdin.Close() })
	defer stopInput()
	interactive := term.IsTerminal(int(os.Stdin.Fd())) && term.IsTerminal(int(os.Stdout.Fd()))
	err := launch(ctx, database, name, os.Args[1:], os.Stdin, os.Stdout, os.Stderr, interactive)
	if err != nil && !errors.Is(err, flag.ErrHelp) && !errors.Is(err, context.Canceled) {
		fmt.Fprintln(os.Stderr, name+":", err)
		return 1
	}
	return 0
}
func launch(ctx context.Context, database, name string, args []string, in io.Reader, out, diag io.Writer, interactive bool) error {
	fs := flag.NewFlagSet(name, flag.ContinueOnError)
	fs.SetOutput(diag)
	addr := fs.String("addr", "", "connect to this database node's host:port instead of discovering it through Tube")
	fs.Usage = func() {
		fmt.Fprintf(diag, "Usage: %s [-addr host:port] [node.cfg]\nDefault: %s in the Tube config directory.\n", name, tube.DefaultTupConfig)
		fs.PrintDefaults()
		fmt.Fprint(diag, "\n", help(database))
	}
	if err := fs.Parse(args); err != nil {
		return err
	}
	if fs.NArg() > 1 {
		return errors.New("expected at most one configuration file")
	}
	path := fs.Arg(0)
	cfg, err := tube.LoadTubeClientConfig(name, path)
	if err != nil {
		return err
	}
	target := *addr
	// A dial address in tup's config points to Tube. Discover the database's
	// own listener unless -addr or a separate client config supplies it.
	if target == "" && path != "" && filepath.Base(path) != tube.DefaultTupConfig {
		target = cfg.RpcCfg.ClientDialToHostPort
	}
	var addresses []string
	if target != "" {
		addresses = []string{target}
	} else {
		addresses, err = discover(ctx, cfg, database)
		if err != nil {
			return err
		}
	}
	var failures []error
	for _, address := range addresses {
		client, err := dbclient.Dial(ctx, cfg.RpcCfg, database, address)
		if err != nil {
			failures = append(failures, fmt.Errorf("%s: %w", address, err))
			continue
		}
		defer client.Close()
		if interactive {
			fmt.Fprintf(out, "Connected to %s at %s\n", database, address)
		}
		return run(ctx, database, in, out, diag, interactive, client.Execute)
	}
	return errors.Join(failures...)
}
