package storesync

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	rpc "github.com/glycerine/rpc25519"
)

// Pre-copy. A member that has to be given a store directory holds up its
// whole view until it has it, and the tablespace is closed meanwhile. For a
// node that restarts on a nearly current store that is short. A new node
// needs everything, and a large database takes hours.
//
// So a node that is about to join first copies a member's store directory
// while it is still outside the roster. That is the pre-copy, named for the
// first phase of a virtual machine's live migration, which this is: copy
// while the source runs, stop it only for what changed meanwhile. (It is not
// a "shadow replica", which in Tube is a replica that receives every update.
// A node that pre-copies receives none. It is in no roster, nobody waits for
// it, and it acknowledges nothing.)
//
// The source has to be a complete and still image: jsync checks every file
// it rebuilds against a checksum of the giver's file, so a file that changes
// while it is read fails the push, and a directory copied while the database
// writes to it would hold half of an update. A serving member's database is
// neither complete on disk nor still. So the giver closes its database
// handle, which leaves the directory a complete image, makes a snapshot of
// the directory beside it (Snapshot), opens the database again and carries
// on. The push reads only the snapshot. The data plane waits for as long as
// the database is closed, under the lock that already orders its writes, so
// nothing is refused or lost; it is late.
//
// How long that is depends on the filesystem. Where it can clone a file
// (APFS; btrfs; XFS made with reflink=1) the snapshot shares the store's
// blocks copy-on-write and takes the same time whatever the size. Where it
// cannot (ext4; XFS made with reflink=0) every file is copied, and the pause
// is the time to copy the store on the giver's own disk.
//
// The node keeps what it was given beside its store, in a pre-copy
// directory, and repeats the push until one sends little (PrecopyConfig).
// Each round sends only what differs from the round before. Then it joins.
// The view change that admits it gives it the store directory in the usual
// way, from a member whose database is closed for the push, and that push
// starts from the pre-copy (Stage): only what changed since the last round
// crosses the network while the tablespace is closed.
//
// The pre-copy is never opened as a database and never becomes a store by
// itself. It is a member's store as of some moment in a view the node was
// not in; a replica that reported holding it would be taken for a witness of
// that view, which it is not. It is only what jsync starts from. The store
// that the node ends up with is, byte for byte, the directory of a member
// that has installed the view, whatever the pre-copy held.

const (
	snapshotMark = ".snap-"
	precopyMark  = ".precopy"
	// A pre-copy directory holds the files and the name of who gave them.
	precopyFiles = "store"
	precopyFrom  = "giver"
)

// SnapshotStats says what a snapshot cost its giver.
type SnapshotStats struct {
	Files int
	Bytes int64
	// Cloned counts the files that were taken as copy-on-write clones. The
	// others were copied.
	Cloned int
	// Paused is how long the database was closed for the snapshot. The
	// member that closes it fills this in.
	Paused time.Duration
}

// reflink makes dst a copy-on-write clone of src. It is set on the systems
// that have a call for that (clone_linux.go, clone_darwin.go) and is nil on
// every other, Windows among them. Where it is set it still fails on a
// filesystem that cannot clone. Nothing calls it but snapshotFile, which
// copies in both cases.
var reflink func(src, dst string) error

// snapshotFile makes dst an independent copy of src, and reports whether it
// is a copy-on-write clone. A clone is tried first; a plain copy is the
// fallback on every system: where there is no call to clone with, and where
// the filesystem refuses it. canClone remembers a refusal, so that the next
// file is not asked for. A copy stops at the deadline, if there is one.
func snapshotFile(src, dst string, mode fs.FileMode, canClone *bool, deadline time.Time) (cloned bool, err error) {
	if *canClone && reflink != nil {
		if reflink(src, dst) == nil {
			return true, nil
		}
		*canClone = false
		os.Remove(dst) // whatever the refused clone left
	}
	_, err = copyFile(src, dst, mode, deadline, 0)
	return false, err
}

// ErrSnapshotSlow says that a snapshot was not made, or was given up,
// because making it would have kept the database closed for longer than the
// member allows. That happens only where the filesystem cannot clone and
// the store is large.
var ErrSnapshotSlow = errors.New("a snapshot would keep the database closed for too long")

// DefaultSnapshotLimit is how long a member lets a snapshot take unless it
// is configured otherwise. Cloning takes milliseconds whatever the size, so
// the limit only ever stops a copy. A member whose database is closed for
// this long answers nothing meanwhile, and every write in its tablespace
// waits for it.
const DefaultSnapshotLimit = 5 * time.Second

// Snapshot makes a directory beside dir that holds an independent copy of
// each of dir's files, and returns its path. The caller has closed whatever
// writes to dir, so the snapshot is one moment of all of them; it may open
// it again as soon as Snapshot returns.
//
// A file is cloned where the filesystem can do that and copied where it
// cannot. It is never hard-linked, as Stage does: a database rewrites its
// files in place, and a second name for the same file would change with it.
//
// If limit is positive and the snapshot is not complete after that long, it
// is given up and removed, and the error is ErrSnapshotSlow. EstimateSnapshot
// says beforehand, without anything being closed, whether that will happen.
func Snapshot(dir string, limit time.Duration) (snap string, stats SnapshotStats, err error) {
	dir = filepath.Clean(dir)
	snap = dir + snapshotMark + rpc.NewCryRandSuffix()
	if err = os.Mkdir(snap, 0700); err != nil {
		return "", stats, err
	}
	var deadline time.Time
	if limit > 0 {
		deadline = time.Now().Add(limit)
	}
	canClone := true
	err = eachFile(dir, func(rel string, info fs.FileInfo) error {
		to := filepath.Join(snap, rel)
		if info.IsDir() {
			return os.Mkdir(to, 0700)
		}
		stats.Files++
		stats.Bytes += info.Size()
		cloned, err := snapshotFile(filepath.Join(dir, rel), to, info.Mode().Perm(), &canClone, deadline)
		if cloned {
			stats.Cloned++
		}
		return err
	})
	if err != nil {
		os.RemoveAll(snap)
		if errors.Is(err, ErrSnapshotSlow) {
			err = fmt.Errorf("%w: the store's files could not be copied within %v", ErrSnapshotSlow, limit)
		}
		return "", stats, err
	}
	return snap, stats, nil
}

// eachFile calls fn for every directory and regular file under dir, parents
// first, with its path relative to dir.
func eachFile(dir string, fn func(rel string, info fs.FileInfo) error) error {
	return filepath.WalkDir(dir, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		rel, err := filepath.Rel(dir, path)
		if err != nil || rel == "." {
			return err
		}
		if !d.IsDir() && !d.Type().IsRegular() {
			return nil
		}
		info, err := d.Info()
		if err != nil {
			return err
		}
		return fn(rel, info)
	})
}

// copyBlock is how much of a file is copied between looks at the clock.
const copyBlock = 8 << 20

// copyFile copies src to dst, which must not exist. With a deadline, it
// stops when the deadline has passed and reports ErrSnapshotSlow. With a
// positive most, it copies no more than that many bytes. It returns the
// bytes copied.
func copyFile(src, dst string, mode fs.FileMode, deadline time.Time, most int64) (int64, error) {
	in, err := os.Open(src)
	if err != nil {
		return 0, err
	}
	defer in.Close()
	out, err := os.OpenFile(dst, os.O_WRONLY|os.O_CREATE|os.O_EXCL, mode)
	if err != nil {
		return 0, err
	}
	var done int64
	for err == nil && (most <= 0 || done < most) {
		if !deadline.IsZero() && time.Now().After(deadline) {
			err = ErrSnapshotSlow
			break
		}
		var n int64
		n, err = io.CopyN(out, in, copyBlock)
		done += n
	}
	if err == io.EOF {
		err = nil
	}
	if cerr := out.Close(); err == nil {
		err = cerr
	}
	return done, err
}

// probeBytes is how much of a store EstimateSnapshot copies to find out how
// fast the disk copies.
const probeBytes = 64 << 20

// EstimateSnapshot says how long Snapshot would take for dir, and what it
// would hold, without making one and with nothing closed: zero if the
// filesystem clones (stats.Cloned is then stats.Files), and otherwise the
// time to copy the store, at the rate at which a sample of its largest file
// was just copied. A member asks before it closes its database, and does
// not close it for a snapshot that it would have to give up.
//
// The files may be written to meanwhile. Only their sizes and the speed of
// the disk are of interest.
func EstimateSnapshot(dir string) (est time.Duration, stats SnapshotStats, err error) {
	dir = filepath.Clean(dir)
	var largest string
	var size int64
	var mode fs.FileMode
	err = eachFile(dir, func(rel string, info fs.FileInfo) error {
		if info.IsDir() {
			return nil
		}
		stats.Files++
		stats.Bytes += info.Size()
		if largest == "" || info.Size() > size {
			largest, size, mode = filepath.Join(dir, rel), info.Size(), info.Mode().Perm()
		}
		return nil
	})
	if err != nil || stats.Files == 0 {
		return 0, stats, err
	}
	// Beside the store, as the snapshot will be: the same filesystem.
	probe := dir + snapshotMark + "probe-" + rpc.NewCryRandSuffix()
	if err = os.Mkdir(probe, 0700); err != nil {
		return 0, stats, err
	}
	defer os.RemoveAll(probe)
	sample := filepath.Join(probe, "sample")
	if reflink != nil {
		if reflink(largest, sample) == nil {
			stats.Cloned = stats.Files
			return 0, stats, nil
		}
		os.Remove(sample)
	}
	start := time.Now()
	n, err := copyFile(largest, sample, mode, time.Time{}, probeBytes)
	took := time.Since(start)
	if err != nil {
		return 0, stats, err
	}
	if n == 0 || took <= 0 {
		return 0, stats, nil // nothing to copy to speak of
	}
	return time.Duration(float64(took) * float64(stats.Bytes) / float64(n)), stats, nil
}

// linkTree gives every file under from a second name under to, which exists
// (stageFile). jsync compares against these and replaces a file by renaming
// a new one over its name, so from is not changed by a push into to.
func linkTree(from, to string) error {
	return filepath.WalkDir(from, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		rel, err := filepath.Rel(from, path)
		if err != nil || rel == "." {
			return err
		}
		if d.IsDir() {
			return os.Mkdir(filepath.Join(to, rel), 0700)
		}
		return stageFile(path, filepath.Join(to, rel))
	})
}

func isDir(path string) bool {
	info, err := os.Stat(path)
	return err == nil && info.IsDir()
}

// precopyBasis returns the directory of pre-copied files beside the store
// at dir, or "" if there is none.
func precopyBasis(dir string) string {
	files := filepath.Join(filepath.Clean(dir)+precopyMark, precopyFiles)
	if isDir(files) {
		return files
	}
	return ""
}

// PrecopyGiver names the member whose directory is pre-copied beside the
// store at dir, or "" if there is no pre-copy. That member's directory is
// the one the pre-copy differs least from, so it is the one to ask first.
func PrecopyGiver(dir string) string {
	if precopyBasis(dir) == "" {
		return ""
	}
	b, err := os.ReadFile(filepath.Join(filepath.Clean(dir)+precopyMark, precopyFrom))
	if err != nil {
		return ""
	}
	return strings.TrimSpace(string(b))
}

// SetPrecopy makes the directory files the pre-copy beside the store at dir,
// as given by the member giver ("" if it is nobody's in particular). files
// is moved, not copied, and has to be on the store's filesystem. A pre-copy
// that was there is replaced.
//
// A round of Taker.Precopy ends with this. It also serves a node that is
// handed a copy of a member's store directory by other means, a backup or a
// disk that was carried over: the view change that admits the node then
// sends what that copy lacks. Whatever the copy holds, the store the node
// ends up with is the directory of a member that has installed the view.
func SetPrecopy(dir, files, giver string) error {
	dir = filepath.Clean(dir)
	root := dir + stagingMark + rpc.NewCryRandSuffix()
	if err := os.Mkdir(root, 0700); err != nil {
		return err
	}
	err := os.Rename(files, filepath.Join(root, precopyFiles))
	if err == nil {
		err = os.WriteFile(filepath.Join(root, precopyFrom), []byte(giver), 0600)
	}
	// A stop between these two leaves no pre-copy, and a staging directory
	// that Clean removes. The node then joins as if it had made none.
	if err == nil {
		err = os.RemoveAll(dir + precopyMark)
	}
	if err == nil {
		err = os.Rename(root, dir+precopyMark)
	}
	if err != nil {
		os.RemoveAll(root)
	}
	return err
}

// DropPrecopy removes the pre-copy beside the store at dir. A member does
// that once it has installed a view: the pre-copy has served or is not
// needed, and it is as large as the store.
func DropPrecopy(dir string) error {
	return os.RemoveAll(filepath.Clean(dir) + precopyMark)
}

// Names are the peer service names of one data plane. A member's own name
// is the prefix followed by its incarnation id.
type Names struct {
	// Sync is the taking side of jsync (Listen), and what a giver's push
	// presents itself as (Push).
	Sync string
	// Precopy is where a member answers requests for a pre-copy.
	Precopy string
}

// Source is a member that gives pre-copies of its store directory.
type Source struct {
	Srv   *rpc.Server
	Base  string // the base server name of the clients it dials
	Names Names
	ID    string
	// Snapshot closes the member's database, calls Snapshot on its store
	// directory, opens the database again, and returns the snapshot. It
	// refuses if the member has no directory to give or is not in a state to
	// close it.
	Snapshot func(ctx context.Context) (dir string, stats SnapshotStats, err error)
}

// precopyAsk asks a member to push a snapshot of its store directory into
// Dir on the node whose server is at Addr and whose jsync side listens as
// Sync.
type precopyAsk struct {
	Dir, Addr, Sync string
}

type precopyAnswer struct {
	Err      string
	Sent     int64
	Snapshot SnapshotStats
}

const (
	askOp = iota + 1
	answerOp
)

// errBusy is the answer of a member that is already giving a pre-copy.
// Each one costs it a snapshot and a reading of its whole store.
const errBusy = "busy with another pre-copy"

// ServePrecopy registers src to answer pre-copy requests on its server. It
// gives one at a time.
//
// The node that asks is not a member; the request says where to push. Like
// everything else on the server, a request arrives on a connection that
// rpc25519 has authenticated, and that is all that is asked of it: whoever
// may connect to a member may be given what it holds.
func ServePrecopy(src Source) error {
	if src.Srv == nil || src.ID == "" || src.Snapshot == nil || src.Names.Sync == "" || src.Names.Precopy == "" {
		return errors.New("invalid pre-copy source")
	}
	busy := new(atomic.Bool)
	return src.Srv.RegisterPeerServiceFunc(src.Names.Precopy+src.ID, func(myPeer *rpc.LocalPeer, ctx context.Context, incoming <-chan *rpc.Circuit) error {
		var wg sync.WaitGroup
		defer wg.Wait()
		for {
			select {
			case c := <-incoming:
				if c == nil {
					return nil
				}
				wg.Add(1)
				go func() {
					defer wg.Done()
					defer c.Close(nil)
					src.answer(ctx, myPeer, c, busy)
				}()
			case <-ctx.Done():
				return ctx.Err()
			case <-myPeer.Halt.ReqStop.Chan:
				return nil
			}
		}
	})
}

func (src Source) answer(ctx context.Context, myPeer *rpc.LocalPeer, c *rpc.Circuit, busy *atomic.Bool) {
	for {
		select {
		case f := <-c.Reads:
			if f == nil {
				return
			}
			if f.FragOp != askOp {
				continue // circuit establishment
			}
			var q precopyAsk
			var a precopyAnswer
			if err := json.Unmarshal(f.Payload, &q); err != nil {
				a.Err = "invalid pre-copy request"
			} else {
				a = src.give(ctx, c, q, busy)
			}
			b, err := json.Marshal(a)
			if err != nil {
				return
			}
			out := c.LpbFrom.NewFragment()
			out.FragOp, out.FragSubject, out.Payload = answerOp, f.FragSubject, b
			if _, err := c.SendOneWay(out, time.Second, 0); err != nil {
				return
			}
		case <-c.Errors:
			return
		case <-c.Halt.ReqStop.Chan:
			return
		case <-ctx.Done():
			return
		case <-myPeer.Halt.ReqStop.Chan:
			return
		}
	}
}

func (src Source) give(ctx context.Context, c *rpc.Circuit, q precopyAsk, busy *atomic.Bool) (a precopyAnswer) {
	if q.Addr == "" || q.Sync == "" || !filepath.IsAbs(q.Dir) {
		a.Err = "invalid pre-copy request"
		return
	}
	if !busy.CompareAndSwap(false, true) {
		a.Err = errBusy
		return
	}
	defer busy.Store(false)
	snap, stats, err := src.Snapshot(ctx)
	a.Snapshot = stats
	if err != nil {
		a.Err = fmt.Sprintf("no snapshot of the store directory: %v", err)
		return
	}
	defer Discard(snap)
	// The push is for whoever is at the other end of this circuit, and ends
	// with it.
	pushing, cancel := context.WithTimeout(ctx, Timeout)
	defer cancel()
	go func() {
		select {
		case <-c.Halt.ReqStop.Chan:
			cancel()
		case <-pushing.Done():
		}
	}()
	a.Sent, err = Push(pushing, src.Srv, src.Base, src.Names.Sync+src.ID, q.Sync, q.Addr, snap, q.Dir)
	if err != nil {
		a.Err = fmt.Sprintf("push of the snapshot: %v", err)
	}
	return
}

// Giver is a member to ask for a pre-copy: its incarnation id and the URL
// of its rpc25519 server.
type Giver struct {
	ID, Addr string
}

// PrecopyConfig says when a node has pre-copied enough to join.
type PrecopyConfig struct {
	// Rounds bounds the number of pushes. The first sends the whole store,
	// and each later one what changed during the one before, so that less
	// is left for the view change. Each costs the giver a snapshot.
	//
	// Zero lets the first round decide. If the giver cloned its files, a
	// snapshot costs it next to nothing, and there are up to three rounds.
	// If it had to copy them, its database was closed for as long as the
	// copy took, and one round is all: another would close it for as long
	// again, to save the view change less than that.
	Rounds int
	// Settle ends the pre-copy after a round that sent no more than this
	// many bytes: the node is as close as another round would leave it.
	// Zero means 16 MiB.
	Settle int64
}

// rounds is how many rounds to make in all, given the first.
func (cfg PrecopyConfig) rounds(first PrecopyRound) int {
	switch {
	case cfg.Rounds > 0:
		return cfg.Rounds
	case first.Snapshot.Cloned < first.Snapshot.Files:
		return 1
	}
	return 3
}

func (cfg PrecopyConfig) settle() int64 {
	if cfg.Settle <= 0 {
		return 16 << 20
	}
	return cfg.Settle
}

// PrecopyRound describes one push.
type PrecopyRound struct {
	From     string // the giver's incarnation id
	Sent     int64  // bytes that crossed the network
	Took     time.Duration
	Snapshot SnapshotStats
}

// PrecopyStats describes a pre-copy. Skipped says why none was made, if
// none was.
type PrecopyStats struct {
	Rounds  []PrecopyRound
	Skipped string
}

// Sent is the number of bytes all rounds sent.
func (s PrecopyStats) Sent() (n int64) {
	for _, r := range s.Rounds {
		n += r.Sent
	}
	return
}

// Taker is a node that pre-copies before it joins.
type Taker struct {
	Srv   *rpc.Server // the giver's push arrives here
	Base  string      // the base server name of the clients it dials
	Names Names
	ID    string // this node's incarnation id, while it pre-copies
	Addr  string // the URL of Srv, for the giver to dial
	Dir   string // the store directory to pre-copy beside
}

// Precopy brings the pre-copy beside t.Dir up to the store directory of one
// of givers, in rounds, until one settles (PrecopyConfig). It stays with the
// giver that answered: two members hold the same records in files that
// differ, so another member's directory is a poor continuation.
//
// A round that fails leaves the pre-copy of the round before. If no giver
// completes a round, Precopy says so and what earlier rounds brought stays.
func (t Taker) Precopy(ctx context.Context, givers []Giver, cfg PrecopyConfig) (stats PrecopyStats, err error) {
	if t.Srv == nil || t.ID == "" || t.Addr == "" || t.Names.Sync == "" || t.Names.Precopy == "" || !filepath.IsAbs(t.Dir) {
		return stats, errors.New("invalid pre-copy taker")
	}
	if len(givers) == 0 {
		return stats, errors.New("no member to pre-copy from")
	}
	dir := filepath.Clean(t.Dir)
	if err = os.MkdirAll(filepath.Dir(dir), 0700); err != nil {
		return stats, err
	}
	var gate Gate
	if err = Listen(t.Srv, t.Names.Sync+t.ID, &gate); err != nil {
		return stats, err
	}
	// A pre-copy from an earlier attempt continues with its giver, if that
	// member is still there.
	if was := PrecopyGiver(dir); was != "" {
		for i, g := range givers {
			if g.ID == was {
				givers = append([]Giver{g}, append(append([]Giver{}, givers[:i]...), givers[i+1:]...)...)
				break
			}
		}
	}
	for most := 1; len(stats.Rounds) < most; {
		var round PrecopyRound
		var failed []string
		done := false
		for i, g := range givers {
			if round, err = t.round(ctx, &gate, dir, g); err == nil {
				givers = []Giver{g}
				done = true
				break
			}
			failed = append(failed, fmt.Sprintf("%s: %v", g.ID, err))
			if ctx.Err() != nil || i == len(givers)-1 {
				break
			}
		}
		if !done {
			return stats, fmt.Errorf("no member gave a pre-copy (%s)", strings.Join(failed, "; "))
		}
		stats.Rounds = append(stats.Rounds, round)
		if round.Sent <= cfg.settle() {
			break
		}
		most = cfg.rounds(stats.Rounds[0])
	}
	return stats, nil
}

// round has g push a snapshot of its store directory into a staging
// directory that starts as the pre-copy of the round before (or, the first
// time, as the store an earlier life of this node left, if any), and then
// makes that the pre-copy.
func (t Taker) round(ctx context.Context, gate *Gate, dir string, g Giver) (round PrecopyRound, err error) {
	start := time.Now()
	round.From = g.ID
	staging := dir + stagingMark + rpc.NewCryRandSuffix()
	if err = os.Mkdir(staging, 0700); err != nil {
		return round, err
	}
	defer func() {
		if err != nil {
			Discard(staging)
		}
	}()
	basis := precopyBasis(dir)
	if basis == "" && isDir(dir) {
		basis = dir
	}
	if basis != "" {
		if err = linkTree(basis, staging); err != nil {
			return round, err
		}
	}
	gate.Expect(t.Names.Sync + g.ID)
	a, err := t.ask(ctx, g, precopyAsk{Dir: staging, Addr: t.Addr, Sync: t.Names.Sync + t.ID})
	gate.Expect("")
	round.Sent, round.Snapshot = a.Sent, a.Snapshot
	if err == nil && a.Err != "" {
		err = errors.New(a.Err)
	}
	if err != nil {
		return round, err
	}
	if err = SetPrecopy(dir, staging, g.ID); err != nil {
		return round, err
	}
	round.Took = time.Since(start)
	return round, nil
}

// ask sends q to g over a client of its own and waits for the answer, which
// comes when the push is complete.
func (t Taker) ask(ctx context.Context, g Giver, q precopyAsk) (a precopyAnswer, err error) {
	endpoint, err := url.Parse(g.Addr)
	if err != nil || endpoint.Host == "" {
		return a, errors.New("invalid address for a pre-copy giver")
	}
	payload, err := json.Marshal(q)
	if err != nil {
		return a, err
	}
	cfg := *t.Srv.GetConfig()
	cfg.BaseServerName = t.Base
	cfg.BaseServerAddr = t.Srv.LocalNetAddr().String()
	cfg.ClientDialToHostPort = endpoint.Host
	cfg.ConnectTimeout = time.Second
	name := t.Names.Precopy + t.ID
	cli, err := rpc.NewClient(name+"-"+rpc.NewCallID("ask"), &cfg)
	if err != nil {
		return a, err
	}
	defer cli.Close()
	if err = cli.StartWithCtx(ctx); err != nil {
		return a, err
	}
	// This end only asks. Nothing is served on the circuits it opens.
	idle := func(myPeer *rpc.LocalPeer, ctx context.Context, incoming <-chan *rpc.Circuit) error {
		for {
			select {
			case c := <-incoming:
				if c == nil {
					return nil
				}
				c.Close(ErrRefused)
			case <-ctx.Done():
				return ctx.Err()
			case <-myPeer.Halt.ReqStop.Chan:
				return nil
			}
		}
	}
	if err = cli.PeerAPI.RegisterPeerServiceFunc(name, idle); err != nil {
		return a, err
	}
	local, err := cli.PeerAPI.StartLocalPeer(ctx, name, "", nil, name, true)
	if err != nil {
		return a, err
	}
	defer local.Close()
	c, _, _, _, err := cli.PeerAPI.PreferExtantRemotePeerGetCircuit(ctx, local, "precopy", "", nil,
		t.Names.Precopy+g.ID, "", g.Addr, time.Second, nil, true)
	if err != nil {
		return a, err
	}
	defer c.Close(nil)
	token := rpc.NewCallID("")
	f := c.LpbFrom.NewFragment()
	f.FragOp, f.FragSubject, f.Payload = askOp, token, payload
	if _, err = c.SendOneWay(f, time.Second, 0); err != nil {
		return a, err
	}
	wait := time.NewTimer(Timeout)
	defer wait.Stop()
	for {
		select {
		case f := <-c.Reads:
			if f == nil {
				return a, errors.New("the pre-copy giver closed the circuit")
			}
			if f.FragOp != answerOp || f.FragSubject != token {
				continue
			}
			return a, json.Unmarshal(f.Payload, &a)
		case <-c.Errors:
			return a, errors.New("the pre-copy giver reported a circuit error")
		case <-c.Halt.ReqStop.Chan:
			return a, errors.New("the circuit to the pre-copy giver closed")
		case <-wait.C:
			return a, context.DeadlineExceeded
		case <-ctx.Done():
			return a, ctx.Err()
		}
	}
}
