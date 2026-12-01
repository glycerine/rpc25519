package main

import (
	"context"
	"fmt"
	"log"
	"net"
	"os"
	"strconv"
	"time"

	"github.com/glycerine/rpc25519/tube"
	"github.com/glycerine/rpc25519/tube/hermes"
	"github.com/glycerine/rpc25519/tube/zeusdb"
)

// Each data service owns its RMember, rpc25519 listener, and membership
// upcalls. Keep the host's resolved DataDir so durable data survives restarts.
func runDatabase(ctx context.Context, name string, cfg tube.TubeConfig, report func(bool)) error {
	table := name
	switch name {
	case "zeus":
		table = "zeusdb"
	case "hermes":
	default:
		return fmt.Errorf("unknown database %q", name)
	}
	cfg.MyName += "-" + name + "-" + tube.CryRand15B()
	cfg.PeerServiceName = tube.TUBE_CLIENT
	cfg.RpcCfg = cfg.RpcCfg.CloneForNewServer()
	cfg.RpcCfg.ClientHostPort = ""
	if cfg.UseSimNet {
		cfg.RpcCfg.ServerAddr = cfg.MyName
	} else {
		host, _, err := net.SplitHostPort(cfg.RpcCfg.ServerAddr)
		if err != nil {
			return err
		}
		cfg.RpcCfg.ServerAddr = net.JoinHostPort(host, "0")
	}
	m := tube.NewRMember(table, &cfg)
	m.TestingAmCzarCh = nil
	if err := m.StartAndWait(); err != nil {
		return err
	}
	defer func() { m.Czar.Halt.RequestStop(); <-m.Czar.Halt.Done.Chan }()
	if err := ctx.Err(); err != nil {
		return err
	}

	var svc interface{ Run(context.Context) error }
	const retry = 150 * time.Millisecond
	// HERMES_RAM_ONLY and ZEUSDB_RAM_ONLY run the data plane without its
	// YogaDB store, for comparison with memory-only systems.
	ramOnly, err := boolEnv(map[string]string{"zeus": "ZEUSDB_RAM_ONLY", "hermes": "HERMES_RAM_ONLY"}[name])
	if err != nil {
		return err
	}
	if name == "zeus" {
		svc, err = zeusdb.Attach(ctx, m, zeusdb.ConfigZeus{Retry: retry, RAM_only: ramOnly})
	} else {
		svc, err = hermes.Attach(ctx, m, hermes.ConfigHermes{Retry: retry, RAM_only: ramOnly})
	}
	if err != nil {
		return err
	}
	log.Printf("launched %s at %s", name, m.TubeClient().BaseServerHostPort())
	report(true)
	defer report(false)
	return svc.Run(ctx)
}

// boolEnv reads an optional boolean environment variable. Unset is false.
func boolEnv(name string) (bool, error) {
	raw := os.Getenv(name)
	if raw == "" {
		return false, nil
	}
	v, err := strconv.ParseBool(raw)
	if err != nil {
		return false, fmt.Errorf("%s=%q is not a boolean", name, raw)
	}
	return v, nil
}
