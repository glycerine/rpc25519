package storesync

import (
	"context"
	"errors"
	"net/url"
	"sync"

	"github.com/glycerine/rpc25519/tube"
)

// Why a node did not pre-copy. None of these is an error: the node joins as
// it would have.
const (
	SkippedNoDisk    = "the node keeps no store on disk"
	SkippedNoMembers = "the tablespace has no members to copy from"
	SkippedInRoster  = "the node's name is in the roster: it restarts on its own store"
)

// PrecopyBeforeJoining is what a node of a data plane runs before it starts
// its RMember. If the node is going to have to be given a store directory,
// it pre-copies one now, while it is outside the roster and nobody waits for
// it (precopy.go). When it returns, start the member.
//
// It runs under a Tube client of its own, with the node's configuration,
// that is closed before it returns. That client reads the list of members
// (tube.PeekMembers) and does nothing else in Raft: it does not ping the
// czar, so it is in no roster, and no view changes on its account.
//
// A node whose name is in the roster does not pre-copy. Either it is
// restarting soon enough that it never left, and carries on from its own
// store, or its earlier incarnation is still listed and everyone is waiting
// for it; in both cases it should join at once. Neither does the first node
// of a tablespace, which has nobody to copy from.
//
// names are the data plane's peer service names, and storePath gives its
// store directory from the path of the node's Tube store, which it must not
// overlap.
func PrecopyBeforeJoining(ctx context.Context, tableSpace string, cfg *tube.TubeConfig, names Names,
	storePath func(tubePath string) (string, error), pc PrecopyConfig) (stats PrecopyStats, err error) {

	if cfg == nil || cfg.MyName == "" || tableSpace == "" || storePath == nil {
		return stats, errors.New("invalid pre-copy configuration")
	}
	if cfg.NoDisk {
		stats.Skipped = SkippedNoDisk
		return stats, nil
	}
	own := *cfg
	if own.RpcCfg != nil {
		// A listener of its own: closing this node must not close what the
		// member, started later from the same configuration, will share.
		own.RpcCfg = own.RpcCfg.CloneForNewServer()
	}
	node := tube.NewTubeNode(own.MyName, &own)
	if err = node.InitAndStart(); err != nil {
		return stats, err
	}
	defer node.Close()
	list, err := tube.PeekMembers(ctx, node, tableSpace)
	if err != nil {
		return stats, err
	}
	givers, listed, err := candidates(list, own.MyName)
	if err != nil {
		return stats, err
	}
	switch {
	case listed:
		stats.Skipped = SkippedInRoster
		return stats, nil
	case len(givers) == 0:
		stats.Skipped = SkippedNoMembers
		return stats, nil
	}
	dir, err := storePath(node.GetKVStorePath())
	if err != nil {
		return stats, err
	}
	me := node.GetMyPeerDetail()
	addr, err := serverURL(me.URL)
	if err != nil {
		return stats, err
	}
	t := Taker{Srv: node.Srv, Base: node.MyPeer.BaseServerName, Names: names, ID: me.PeerID, Addr: addr, Dir: dir}
	return t.Precopy(ctx, givers, pc)
}

// candidates lists the members of list as givers, the czar first, and says
// whether the node name is among them.
func candidates(list *tube.ReliableMembershipList, name string) (givers []Giver, listed bool, err error) {
	if list == nil {
		return nil, false, nil
	}
	add := func(d *tube.PeerDetailPlus) error {
		if d == nil || d.Det == nil || d.Det.Name == "" || d.Det.PeerID == "" {
			return nil
		}
		if d.Det.Name == name {
			listed = true
			return nil
		}
		addr, err := serverURL(d.Det.URL)
		if err != nil {
			return err
		}
		givers = append(givers, Giver{ID: d.Det.PeerID, Addr: addr})
		return nil
	}
	if err = add(list.CzarDet); err != nil {
		return nil, false, err
	}
	if list.PeerNames != nil {
		for _, d := range list.PeerNames.All() {
			if err = add(d); err != nil {
				return nil, false, err
			}
		}
	}
	return givers, listed, nil
}

// serverURL keeps the scheme and host of a peer URL: the listening server.
func serverURL(peer string) (string, error) {
	u, err := url.Parse(peer)
	if err != nil || u.Scheme == "" || u.Host == "" {
		return "", errors.New("invalid Tube peer URL " + peer)
	}
	return u.Scheme + "://" + u.Host, nil
}

// Upcalls are what an RMember published while its data plane could not take
// it, in the order they came.
type Upcalls struct {
	Grants  []tube.OperatingLeaseRenewal
	Rosters []*tube.PingReply
}

// HoldUpcalls takes the member's operating grants and membership upcalls
// off its channels until the returned function is called, which returns
// them. A data plane calls it around the time its database is closed for a
// snapshot, and then handles what was held as if it had just arrived.
//
// It is for the member's sake. An RMember publishes grants and upcalls on
// channels of ten, from the goroutine that also sends its heartbeats. A data
// plane that takes none for ten heartbeats stops that goroutine, and the
// czar then drops the member (or, if the member is the czar, its lease runs
// out). A snapshot that has to copy a large store can take that long. The
// member is not stuck; it is giving a pre-copy, and must keep its seat.
func HoldUpcalls(m *tube.RMember) (release func() Upcalls) {
	var held Upcalls
	stop, done := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(done)
		for {
			select {
			case g := <-m.OperatingLeaseRenewCh:
				held.Grants = append(held.Grants, g)
			case u := <-m.UpcallMembershipChangeCh:
				held.Rosters = append(held.Rosters, u)
			case <-stop:
				return
			}
		}
	}()
	var once sync.Once
	return func() Upcalls {
		once.Do(func() {
			close(stop)
			<-done
		})
		return held
	}
}
