// Package storesync carries a replica's store directory to another member
// with jsync, called through its Go API. Files are compared in chunks and
// only the chunks that differ cross the network, so a node that restarts on
// a store that is nearly current is caught up for the cost of what it missed.
//
// ZeusDB and Hermes use it the same way. The member that needs the directory
// (the taker) asks, over its own protocol, a member that holds it (the
// giver). The giver makes its directory a complete and still image, calls
// Push, and tells the taker when it is done. jsync brings the destination
// directory up to date one file at a time: it compares the file there with
// the giver's, writes the new version beside it, and renames that over it.
// The directory as a whole is in between until the push is complete, so the
// destination is never the taker's store but a staging directory beside it;
// see Stage.
package storesync

import (
	"context"
	"errors"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"time"

	"github.com/glycerine/idem"
	rpc "github.com/glycerine/rpc25519"
	"github.com/glycerine/rpc25519/jsync"
)

// Timeout bounds one directory push. It is long because the first copy of a
// large store is long; a push that stops making progress ends with the
// connection.
const Timeout = 6 * time.Hour

// ErrRefused is returned to a pusher that the taker's gate does not admit.
var ErrRefused = errors.New("store directory push refused")

// Gate admits jsync circuits only from the one service a taker has asked for
// its directory, and only while it waits for it. jsync writes where the
// pushing side says, so nobody else may push.
type Gate struct {
	mu   sync.Mutex
	from string
}

// Expect opens the gate to circuits from the peer service named service, or
// shuts it when service is empty.
func (g *Gate) Expect(service string) {
	g.mu.Lock()
	g.from = service
	g.mu.Unlock()
}

func (g *Gate) admits(service string) bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.from != "" && service == g.from
}

var aliasOps sync.Once

// Listen registers the taking side of jsync on srv under the peer service
// name service. Circuits that gate does not admit are closed.
func Listen(srv *rpc.Server, service string, gate *Gate) error {
	aliasOps.Do(jsync.AliasRsyncOps)
	return srv.RegisterPeerServiceFunc(service, func(myPeer *rpc.LocalPeer, ctx context.Context, incoming <-chan *rpc.Circuit) error {
		// One jsync service per start: it is finished when it returns.
		svc := jsync.NewSyncService(make(chan *jsync.RequestToSyncPath))
		svc.U = srv
		svc.ServiceName = service
		admitted := make(chan *rpc.Circuit)
		go func() {
			for {
				select {
				case c := <-incoming:
					if c == nil {
						return
					}
					if !gate.admits(c.RemoteServiceName) {
						c.Close(ErrRefused)
						continue
					}
					select {
					case admitted <- c:
					case <-ctx.Done():
						return
					}
				case <-ctx.Done():
					return
				case <-myPeer.Halt.ReqStop.Chan:
					return
				}
			}
		}()
		return svc.Start(myPeer, ctx, admitted)
	})
}

// Push sends the directory from to the directory to on the node whose server
// is at addr and whose taking side listens as remoteService. It dials a
// client of its own, configured like srv, and presents itself as
// localService, which is what the taker's gate has to expect. It returns the
// bytes that crossed the network.
//
// The contents of every file are compared (jsync's IgnoreTimes). Database
// files are rewritten in place: two of them can differ and still agree in
// size and modification time.
func Push(ctx context.Context, srv *rpc.Server, baseServerName, localService, remoteService, addr, from, to string) (int64, error) {
	return push(ctx, srv, baseServerName, localService, remoteService, addr, from, to, "")
}

// push is Push, leaving out the paths under from that match the Go regular
// expression ignore (jsync's GiverIgnorePathsRegex); none if it is empty.
func push(ctx context.Context, srv *rpc.Server, baseServerName, localService, remoteService, addr, from, to, ignore string) (int64, error) {
	endpoint, err := url.Parse(addr)
	if err != nil || endpoint.Host == "" {
		return 0, errors.New("invalid address for a store directory push")
	}
	aliasOps.Do(jsync.AliasRsyncOps)
	cfg := *srv.GetConfig()
	cfg.BaseServerName = baseServerName
	cfg.BaseServerAddr = srv.LocalNetAddr().String()
	cfg.ClientDialToHostPort = endpoint.Host
	cfg.ConnectTimeout = time.Second
	cli, err := rpc.NewClient(localService+"-"+rpc.NewCallID("push"), &cfg)
	if err != nil {
		return 0, err
	}
	defer cli.Close()
	if err = cli.StartWithCtx(ctx); err != nil {
		return 0, err
	}
	reqs := make(chan *jsync.RequestToSyncPath)
	svc := jsync.NewSyncService(reqs)
	svc.U = cli
	svc.ServiceName = localService
	if err = cli.RegisterPeerServiceFunc(localService, svc.Start); err != nil {
		return 0, err
	}
	local, err := cli.StartLocalPeer(ctx, localService, "", nil, localService+"-"+rpc.NewCallID("push"), false)
	if err != nil {
		return 0, err
	}
	defer local.Close()
	req := &jsync.RequestToSyncPath{
		GiverPath: from, TakerPath: to, GiverIsDir: true, TakerIsDir: true, RemoteTakes: true,
		IgnoreTimes:             true,
		GiverIgnorePathsRegex:   ignore,
		Done:                    idem.NewIdemCloseChan(),
		ToRemotePeerServiceName: remoteService,
		ToRemoteNetAddr:         cli.RemoteAddr(),
		SyncFromHostname:        rpc.Hostname,
		SyncFromHostCID:         rpc.HostCID,
		GiverDirAbs:             filepath.Dir(from),
		UpdateProgress:          make(chan *jsync.ProgressUpdate, 100),
	}
	select {
	case reqs <- req:
	case <-ctx.Done():
		return 0, ctx.Err()
	case <-svc.Halt.ReqStop.Chan:
		return 0, errors.New("store directory push could not start")
	}
	for {
		select {
		case <-req.UpdateProgress:
		case <-req.Done.Chan:
			if req.Errs != "" {
				return 0, errors.New(req.Errs)
			}
			return req.BytesSent, nil
		case <-ctx.Done():
			return 0, ctx.Err()
		case <-svc.Halt.ReqStop.Chan:
			return 0, errors.New("store directory push ended early")
		}
	}
}

// lockFileRegex matches a lock file: one whose name ends in .lock, in
// either case. A store directory holds two, the data plane's own
// (hermes.lock, zeusdb.lock) and YogaDB's FLEXDB.LOCK.
const lockFileRegex = `(?i)\.lock$`

var lockFile = regexp.MustCompile(lockFileRegex)

// isLockFile reports whether the file at path is a lock file (lockFileRegex).
func isLockFile(path string) bool {
	return lockFile.MatchString(path)
}

// PushStore sends a store directory as Push does, without its lock files
// (isLockFile). A member gives its store directory with this.
//
// A lock file is not data, and it must not be read by the process that
// holds the lock on it. The locks are fcntl locks (vfs.FS.Lock), and a
// process loses such a lock on a file the moment it closes any descriptor
// for that file, whichever descriptor took the lock. jsync opens and closes
// every file it pushes. A member that pushed its lock file would go on
// without the lock, and a second process could open its store.
//
// So jsync is told to leave the lock files out (GiverIgnorePathsRegex): the
// giver does not list them, so it never opens them, and the taker keeps its
// own. The store is not written to while it is pushed; its giver has closed
// its database. The node that is given the directory puts a lock file of its
// own there.
func PushStore(ctx context.Context, srv *rpc.Server, baseServerName, localService, remoteService, addr, from, to string) (int64, error) {
	return push(ctx, srv, baseServerName, localService, remoteService, addr, filepath.Clean(from), to, lockFileRegex)
}

// A push must never write into the taker's store. jsync replaces a
// directory's files one by one, so a push that stops halfway leaves a mixture
// of two stores, and the taker's request can fail while the push goes on. So
// the taker does not hand out its store directory. It stages a directory
// beside it that holds the same files, has the push rewrite that, and
// exchanges the two only once it has been told the push is complete. Until
// then its store is whole; a push that outlives its taker's patience writes
// to a directory nobody uses.
//
// Staging does not copy the store. Each file gets a second name in the
// staging directory: a hard link, or a copy-on-write clone on macOS, where
// hard links are slow. A YogaDB store is a directory of a few files whatever
// its size, so that is a few of them per take.

const stagingMark, previousMark = ".sync-", ".prev-"

// Stage makes a directory beside dir holding a second name for each of dir's
// files (stageFile), and returns its path. jsync compares against these, so
// only what differs from the store is sent. dir is not changed by a push
// into the staging directory: jsync writes a new file and renames it over
// the old name; it does not write in place.
//
// If the node pre-copied a member's directory before it joined (precopy.go),
// the staging directory starts as the pre-copy instead: that is the newer of
// the two, and what the push then sends is what changed since.
func Stage(dir string) (string, error) {
	dir = filepath.Clean(dir)
	staging := dir + stagingMark + rpc.NewCryRandSuffix()
	if err := os.Mkdir(staging, 0700); err != nil {
		return "", err
	}
	basis := dir
	if pre := precopyBasis(dir); pre != "" {
		basis = pre
	}
	if err := linkTree(basis, staging); err != nil {
		os.RemoveAll(staging)
		return "", err
	}
	return staging, nil
}

// Commit makes staging, which a completed push has turned into the giver's
// directory, the store at dir, and removes what dir held and the pre-copy,
// which has served.
func Commit(dir, staging string) error {
	dir = filepath.Clean(dir)
	previous := dir + previousMark + rpc.NewCryRandSuffix()
	if err := os.Rename(dir, previous); err != nil {
		return err
	}
	if err := os.Rename(staging, dir); err != nil {
		_ = os.Rename(previous, dir)
		return err
	}
	if err := os.RemoveAll(previous); err != nil {
		return err
	}
	return DropPrecopy(dir)
}

// Discard removes a staging directory whose push did not complete, and what
// jsync left beside it.
func Discard(staging string) {
	if staging == "" {
		return
	}
	os.RemoveAll(staging)
	if beside, err := filepath.Glob(filepath.Clean(staging) + ".*"); err == nil {
		for _, path := range beside {
			os.RemoveAll(path)
		}
	}
}

// Clean runs before a store at dir is opened. It removes what an earlier
// process left beside it: staging directories, the scratch directory of a
// pre-copy that it was giving, and, if that process stopped in the middle of
// Commit, it puts the previous store back. A pre-copy is left: the node made
// it to join with.
func Clean(dir string) error {
	dir = filepath.Clean(dir)
	siblings, err := filepath.Glob(dir + ".*")
	if err != nil {
		return err
	}
	if _, err := os.Stat(dir); errors.Is(err, os.ErrNotExist) {
		for _, path := range siblings {
			if strings.HasPrefix(path, dir+previousMark) {
				if err := os.Rename(path, dir); err != nil {
					return err
				}
				break
			}
		}
	}
	for _, path := range siblings {
		if strings.HasPrefix(path, dir+stagingMark) || strings.HasPrefix(path, dir+previousMark) ||
			strings.HasPrefix(path, dir+snapshotMark) {
			if _, err := os.Stat(path); err == nil {
				if err := os.RemoveAll(path); err != nil {
					return err
				}
			}
		}
	}
	return nil
}
