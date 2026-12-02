package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"github.com/glycerine/rpc25519/tube"
	hermes "github.com/glycerine/rpc25519/tube/hermes"
	"github.com/glycerine/rpc25519/tube/storesync"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx); err != nil && !errors.Is(err, context.Canceled) {
		stopOn(err)
	}
}

func run(ctx context.Context) error {
	const tableSpace = "hermes"
	const retryInterval = 150 * time.Millisecond
	const quiet, useSimNet, isTest = false, false, false
	cfg, err := tube.LoadFromDiskTubeConfig("hermes", quiet, useSimNet, isTest)
	if err != nil {
		return err
	}
	if cfg.ClockDriftBound <= 0 {
		cfg.ClockDriftBound = 500 * time.Millisecond
	}

	// HERMES_RAM_ONLY runs the data plane without its YogaDB store, for
	// comparison with memory-only systems.
	hcfg := hermes.ConfigHermes{Retry: retryInterval}
	if raw := os.Getenv("HERMES_RAM_ONLY"); raw != "" {
		if hcfg.RAM_only, err = strconv.ParseBool(raw); err != nil {
			return fmt.Errorf("HERMES_RAM_ONLY=%q is not a boolean", raw)
		}
	}

	// A node that will have to be given the store copies a member's store
	// before it joins, while it is outside the roster and the tablespace
	// serves (hermes/precopy.go). The member is not closed or paused for it.
	// The view change that admits the node then sends only what differs.
	// Without the pre-copy the node still joins correctly; the tablespace is
	// closed for the whole copy.
	// HERMES_NO_PRECOPY=true joins without it.
	skip := false
	if raw := os.Getenv("HERMES_NO_PRECOPY"); raw != "" {
		if skip, err = strconv.ParseBool(raw); err != nil {
			return fmt.Errorf("HERMES_NO_PRECOPY=%q is not a boolean", raw)
		}
	}
	if !hcfg.RAM_only && !skip {
		stats, err := hermes.Precopy(ctx, tableSpace, cfg, storesync.PrecopyConfig{})
		switch {
		case ctx.Err() != nil:
			return ctx.Err()
		case err != nil && len(stats.Rounds) > 0:
			vv("Hermes pre-copy stopped after %d rounds and %d bytes; joining with what it brought: %v", len(stats.Rounds), stats.Sent(), err)
		case err != nil:
			vv("Hermes pre-copy was not made; joining without it: %v", err)
		case stats.Skipped != "":
			vv("Hermes joins without a pre-copy: %s", stats.Skipped)
		}
		if stats.Skipped == "" {
			for i, r := range stats.Rounds {
				vv("Hermes pre-copy round %d: %d bytes from %s in %v; %d files of %d bytes, and a log of %d bytes of what it wrote meanwhile",
					i+1, r.Sent, r.From, r.Took, r.Files, r.Bytes, r.Log)
			}
		}
	}

	member := tube.NewRMember(tableSpace, cfg)
	member.Start()
	<-member.Ready.Chan // Czar is initialized before Ready closes.
	defer func() {
		member.Czar.Halt.RequestStop()
		<-member.Czar.Halt.Done.Chan
	}()

	service, err := hermes.Attach(ctx, member, hcfg)
	if err != nil {
		return err
	}
	vv("Hermes attached to Tube member %s at %s", member.Name, cfg.RpcCfg.ServerAddr)
	return service.Run(ctx)
}
