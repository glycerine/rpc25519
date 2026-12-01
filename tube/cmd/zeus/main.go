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
	cfg, err := tube.LoadTubeClientConfig("zeus", configPath)
	if err != nil {
		return err
	}
	if cfg.ClockDriftBound <= 0 {
		cfg.ClockDriftBound = 500 * time.Millisecond
	}

	member := tube.NewRMember("zeusdb", cfg)
	member.Start()
	<-member.Ready.Chan
	defer func() {
		member.Czar.Halt.RequestStop()
		<-member.Czar.Halt.Done.Chan
	}()

	// ZEUSDB_RAM_ONLY runs the data plane without its YogaDB store, for
	// comparison with memory-only systems.
	zcfg := zeusdb.ConfigZeus{Retry: 150 * time.Millisecond}
	if raw := os.Getenv("ZEUSDB_RAM_ONLY"); raw != "" {
		if zcfg.RAM_only, err = strconv.ParseBool(raw); err != nil {
			return fmt.Errorf("ZEUSDB_RAM_ONLY=%q is not a boolean", raw)
		}
	}
	service, err := zeusdb.Attach(ctx, member, zcfg)
	if err != nil {
		return err
	}
	log.Printf("ZeusDB attached to Tube member %s at %s", member.Name, cfg.RpcCfg.ServerAddr)
	return service.Run(ctx)
}
