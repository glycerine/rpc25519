package main

import (
	"context"
	"errors"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/glycerine/rpc25519/tube"
	hermes "github.com/glycerine/rpc25519/tube/hermes"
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

	member := tube.NewRMember(tableSpace, cfg)
	member.Start()
	<-member.Ready.Chan // Czar is initialized before Ready closes.
	defer func() {
		member.Czar.Halt.RequestStop()
		<-member.Czar.Halt.Done.Chan
	}()

	service, err := hermes.Attach(ctx, member, retryInterval)
	if err != nil {
		return err
	}
	vv("Hermes attached to Tube member %s at %s", member.Name, cfg.RpcCfg.ServerAddr)
	return service.Run(ctx)
}
