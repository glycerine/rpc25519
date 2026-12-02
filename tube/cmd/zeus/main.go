// Command zeus runs a ZeusDB data node backed by Tube membership.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"github.com/glycerine/rpc25519/tube"
	"github.com/glycerine/rpc25519/tube/storesync"
	"github.com/glycerine/rpc25519/tube/zeusdb"
)

func main() {
	flag.Usage = func() {
		fmt.Fprintln(flag.CommandLine.Output(), "Usage: zeus [node.cfg]")
		fmt.Fprintln(flag.CommandLine.Output(), "Without a path, zeus uses zeus.default.cfg in the Tube configuration directory.")
	}
	flag.Parse()
	if flag.NArg() > 1 {
		flag.Usage()
		os.Exit(2)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, flag.Arg(0)); err != nil && !errors.Is(err, context.Canceled) {
		log.Fatalf("zeus: %v", err)
	}
}

func run(ctx context.Context, configPath string) error {
	const tableSpace = "zeusdb"
	cfg, err := tube.LoadTubeClientConfig("zeus", configPath)
	if err != nil {
		return err
	}
	if cfg.ClockDriftBound <= 0 {
		cfg.ClockDriftBound = 500 * time.Millisecond
	}

	// ZEUSDB_RAM_ONLY runs the data plane without its YogaDB store, for
	// comparison with memory-only systems.
	zcfg := zeusdb.ConfigZeus{Retry: 150 * time.Millisecond}
	if raw := os.Getenv("ZEUSDB_RAM_ONLY"); raw != "" {
		if zcfg.RAM_only, err = strconv.ParseBool(raw); err != nil {
			return fmt.Errorf("ZEUSDB_RAM_ONLY=%q is not a boolean", raw)
		}
	}

	// A node that will have to be given the store copies a member's store
	// before it joins, while it is outside the roster and the tablespace
	// serves (zeusdb/precopy.go). The member is not closed or paused for it.
	// The view change that admits the node then sends only what differs.
	// Without the pre-copy the node still joins correctly; the tablespace is
	// closed for the whole copy.
	// ZEUSDB_NO_PRECOPY=true joins without it.
	skip := false
	if raw := os.Getenv("ZEUSDB_NO_PRECOPY"); raw != "" {
		if skip, err = strconv.ParseBool(raw); err != nil {
			return fmt.Errorf("ZEUSDB_NO_PRECOPY=%q is not a boolean", raw)
		}
	}
	if !zcfg.RAM_only && !skip {
		stats, err := zeusdb.Precopy(ctx, tableSpace, cfg, storesync.PrecopyConfig{})
		switch {
		case ctx.Err() != nil:
			return ctx.Err()
		case err != nil && len(stats.Rounds) > 0:
			log.Printf("ZeusDB pre-copy stopped after %d rounds and %d bytes; joining with what it brought: %v", len(stats.Rounds), stats.Sent(), err)
		case err != nil:
			log.Printf("ZeusDB pre-copy was not made; joining without it: %v", err)
		case stats.Skipped != "":
			log.Printf("ZeusDB joins without a pre-copy: %s", stats.Skipped)
		}
		if stats.Skipped == "" {
			for i, r := range stats.Rounds {
				log.Printf("ZeusDB pre-copy round %d: %d bytes from %s in %v; %d files of %d bytes, and a log of %d bytes of what it wrote meanwhile",
					i+1, r.Sent, r.From, r.Took, r.Files, r.Bytes, r.Log)
			}
		}
	}

	member := tube.NewRMember(tableSpace, cfg)
	member.Start()
	<-member.Ready.Chan
	defer func() {
		member.Czar.Halt.RequestStop()
		<-member.Czar.Halt.Done.Chan
	}()

	service, err := zeusdb.Attach(ctx, member, zcfg)
	if err != nil {
		return err
	}
	log.Printf("ZeusDB attached to Tube member %s at %s", member.Name, cfg.RpcCfg.ServerAddr)
	return service.Run(ctx)
}
