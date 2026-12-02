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
	"slices"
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
// So a node that is about to join first copies a member's store while it is
// still outside the roster. That is the pre-copy, named for the first phase
// of a virtual machine's live migration, which this is: copy while the
// source runs, stop it only for what changed meanwhile. (It is not a "shadow
// replica", which in Tube is a replica that receives every update. A node
// that pre-copies receives none. It is in no roster, nobody waits for it,
// and it acknowledges nothing.)
//
// The member that gives it is serving. jsync needs files that do not change
// under it, and a database's files, copied while it writes to them, hold
// half of an update. So the giver puts its database into YogaDB's snapshot
// mode (BeginSnapshot; SNAPSHOT_MODE.md in yogadb says how it works). From
// that call on the database's files are one durable moment of it and nothing
// writes to them. The database goes on serving, reads and writes alike, and
// keeps what is written in a log of its own beside them. The giver pushes
// the frozen files with jsync, for as long as that takes. Then it ends
// snapshot mode (EndSnapshot): YogaDB folds what it logged into the
// database's files and hands the giver a log of everything that was written
// between the two calls, as files. The giver pushes those as well, and the
// node replays them on its copy (InjestSnapshotWAL). What the node then
// holds is the giver's database as it was when the push of its files ended,
// not as it was when that push began.
//
// The giver's database is never closed for this and nothing waits for it.
// What it pays is the reading of its files, and, when it leaves snapshot
// mode after having been written to, a second writing of them by YogaDB: it
// needs free space of the size of its store, and does not begin without
// (roomToEnd).
//
// The node keeps what it was given beside its store, in a pre-copy
// directory, and repeats the round while the giver logs much during one
// (PrecopyConfig). Then it joins. The view change that admits it gives it
// the store directory in the usual way, from a member whose database is
// closed for the push, and that push starts from the pre-copy (Stage): only
// what differs crosses the network while the tablespace is closed.
//
// The pre-copy is opened as a database for one thing, to replay the giver's
// log, by the node that pre-copies and where it lies. It never becomes a
// store by itself. It is a member's store as of some moment in a view the
// node was not in; a replica that reported holding it would be taken for a
// witness of that view, which it is not. It is only what jsync starts from.
// The store that the node ends up with is, byte for byte, the directory of a
// member that has installed the view, whatever the pre-copy held.

const (
	snapshotMark = ".snap-"
	precopyMark  = ".precopy"
	// A pre-copy directory holds the files and the name of who gave them.
	precopyFiles = "store"
	precopyFrom  = "giver"
	// A giver's scratch directory holds names for its frozen files, and
	// then the log.
	viewDir = "files"
	logDir  = "log"
)

// reflink makes dst a copy-on-write clone of src. It is set on the systems
// that have a call for that (clone_linux.go, clone_darwin.go) and is nil on
// every other, Windows among them. Where it is set it still fails on a
// filesystem that cannot clone. Nothing calls it but ownCopy, which copies
// in both cases.
var reflink func(src, dst string) error

// ownCopy makes dst an independent copy of src, and reports whether it is a
// copy-on-write clone. A clone is tried first; a plain copy is the fallback
// on every system: where there is no call to clone with, and where the
// filesystem refuses it. canClone remembers a refusal, so that the next file
// is not asked for.
func ownCopy(src, dst string, mode fs.FileMode, canClone *bool) (cloned bool, err error) {
	if *canClone && reflink != nil {
		if reflink(src, dst) == nil {
			return true, nil
		}
		*canClone = false
		os.Remove(dst) // whatever the refused clone left
	}
	_, err = copyFile(src, dst, mode)
	return false, err
}

// copyFile copies src to dst, which must not exist, and returns the bytes
// copied.
func copyFile(src, dst string, mode fs.FileMode) (int64, error) {
	in, err := os.Open(src)
	if err != nil {
		return 0, err
	}
	defer in.Close()
	out, err := os.OpenFile(dst, os.O_WRONLY|os.O_CREATE|os.O_EXCL, mode)
	if err != nil {
		return 0, err
	}
	n, err := io.Copy(out, in)
	if cerr := out.Close(); err == nil {
		err = cerr
	}
	return n, err
}

// moveFile gives the file src the name dst: by renaming it, or, where the
// two are not on one filesystem, by copying it and removing it.
func moveFile(src, dst string, mode fs.FileMode) error {
	if os.Rename(src, dst) == nil {
		return nil
	}
	if _, err := copyFile(src, dst, mode); err != nil {
		os.Remove(dst)
		return err
	}
	return os.Remove(src)
}

// viewFile gives the frozen file src a name at dst for a push to read: a
// second name for the same file where the filesystem has those (stageFile),
// and a copy of it where it has not. Either is one moment of the file,
// because nothing writes to it while its database is in snapshot mode. A
// second name stays that moment even if the store directory is replaced
// meanwhile, which a path into the directory would not.
func viewFile(src, dst string, mode fs.FileMode, canClone *bool) error {
	if stageFile(src, dst) == nil {
		return nil
	}
	os.Remove(dst)
	_, err := ownCopy(src, dst, mode, canClone)
	return err
}

// viewOf names each of files in the new directory view (viewFile). It
// returns the names, which are the files' own, and their size together.
func viewOf(files []string, view string) (names []string, size int64, err error) {
	if len(files) == 0 {
		return nil, 0, errors.New("the database froze no files")
	}
	if err = os.Mkdir(view, 0700); err != nil {
		return nil, 0, err
	}
	canClone := true
	for _, f := range files {
		info, err := os.Stat(f)
		if err != nil {
			return nil, 0, err
		}
		name := filepath.Base(f)
		if !info.Mode().IsRegular() || slices.Contains(names, name) {
			return nil, 0, fmt.Errorf("%q cannot be given: it is no file, or is listed twice", f)
		}
		if err = viewFile(f, filepath.Join(view, name), info.Mode().Perm(), &canClone); err != nil {
			return nil, 0, err
		}
		names = append(names, name)
		size += info.Size()
	}
	return names, size, nil
}

// logName names the i-th file of a log on its way from a giver to a node.
// The order of the names is the order to replay them in.
func logName(i int) string { return fmt.Sprintf("%08d.log", i) }

// moveLog moves the files of log into the directory to, as logName names
// them, and returns how many there are and their size together. If it
// cannot, none is left where it was.
func moveLog(log []string, to string) (n int, size int64, err error) {
	for i, p := range log {
		info, err := os.Stat(p)
		if err == nil {
			err = moveFile(p, filepath.Join(to, logName(i)), info.Mode().Perm())
		}
		if err != nil {
			RemoveLog(log[i:])
			return n, size, err
		}
		n++
		size += info.Size()
	}
	return n, size, nil
}

// RemoveLog removes the files of a log that nobody is going to replay: that
// of a round whose push failed, and that of a database that is found in
// snapshot mode when it is opened, left there by a process that stopped
// while it was giving a pre-copy.
func RemoveLog(log []string) error {
	var first error
	for _, p := range log {
		if err := os.Remove(p); err != nil && !errors.Is(err, fs.ErrNotExist) && first == nil {
			first = err
		}
	}
	return first
}

// freeSpace says how many bytes this process may still write to the
// filesystem that holds dir. It is set on the systems that have a call for
// that (space_statfs.go, space_windows.go) and is nil on any other. Nothing
// calls it but roomToEnd, which takes it that there is room where it cannot
// ask.
var freeSpace func(dir string) (int64, error)

// endReserve is what a giver wants free beyond what leaving snapshot mode
// takes, and roomEvery how often it looks while it pushes.
const endReserve = 64 << 20

var roomEvery = 2 * time.Second

// roomToEnd reports an error if the database in dir may be short of the room
// it needs to leave snapshot mode. frozen is the size of the files it froze.
// EndSnapshot writes those a second time, with what was logged since folded
// in, and writes the log that it hands over; so the room is the frozen files
// once more and, twice, what the directory has grown by since.
//
// A giver asks before it lets a push begin and while the push runs, and
// ends the snapshot while it still can. A database that cannot leave
// snapshot mode keeps logging until its disk is full.
func roomToEnd(dir string, frozen int64) error {
	if freeSpace == nil {
		return nil
	}
	free, err := freeSpace(dir)
	if err != nil {
		return nil // no telling
	}
	grown := max(0, dirSize(dir)-frozen)
	if need := frozen + 2*grown + endReserve; free < need {
		return fmt.Errorf("%d bytes are free on the store's disk, and its database may need %d to leave snapshot mode again", free, need)
	}
	return nil
}

// dirSize is the size of the files under dir together. Files come and go
// under a database that is running; what cannot be read is not counted.
func dirSize(dir string) (size int64) {
	filepath.WalkDir(dir, func(path string, d fs.DirEntry, err error) error {
		if err != nil || d == nil || !d.Type().IsRegular() {
			return nil
		}
		if info, err := d.Info(); err == nil {
			size += info.Size()
		}
		return nil
	})
	return size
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

// keepOnly removes from dir everything but the files named, and reports an
// error unless each of those is there. A node does this to the directory it
// was pushed a member's frozen files into, before its database opens it:
// YogaDB keeps a record of the mode a database is in beside the database's
// files, and one that the directory started with, from the store of an
// earlier life or from the round before, says nothing true about these.
func keepOnly(dir string, names []string) error {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return err
	}
	found := 0
	for _, e := range entries {
		if e.Type().IsRegular() && slices.Contains(names, e.Name()) {
			found++
			continue
		}
		if err := os.RemoveAll(filepath.Join(dir, e.Name())); err != nil {
			return err
		}
	}
	if found == 0 || found != len(names) {
		return fmt.Errorf("the directory holds %d of the %d files it was to be given", found, len(names))
	}
	return nil
}

// unshare gives dir a file of its own wherever it has only a second name
// for a file of basis, which is what a staging directory has for every file
// that a push found no different (linkTree). A push never writes to those.
// Replaying a log does: it writes to the database's files where they are,
// and through a second name it would write to basis too, which is the store
// the node still has, or the pre-copy it keeps if this round fails.
func unshare(dir, basis string) error {
	if basis == "" {
		return nil
	}
	canClone := true
	return eachFile(dir, func(rel string, info fs.FileInfo) error {
		if info.IsDir() {
			return nil
		}
		other, err := os.Stat(filepath.Join(basis, rel))
		if err != nil || !os.SameFile(info, other) {
			return nil
		}
		path := filepath.Join(dir, rel)
		own := path + ".own"
		if _, err := ownCopy(path, own, info.Mode().Perm(), &canClone); err != nil {
			os.Remove(own)
			return err
		}
		return os.Rename(own, path)
	})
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

// Source is a member that gives pre-copies of its store.
type Source struct {
	Srv   *rpc.Server
	Base  string // the base server name of the clients it dials
	Names Names
	ID    string
	// Begin puts the member's database into snapshot mode. It returns the
	// store directory and the absolute paths of the files that now hold one
	// moment of the database, and that nothing writes to before End. It
	// refuses if the member has no directory or is not in a state to give
	// one.
	Begin func(ctx context.Context) (dir string, files []string, err error)
	// End takes the database out of snapshot mode again. It gives keep the
	// log of what was written since Begin: files, in the order to replay
	// them, that are keep's to move or to remove, and that lie in the store
	// directory until it has. Only when keep has returned may the member
	// close its database or give its directory to anyone. End follows every
	// Begin that succeeded, whatever became of the push.
	End func(ctx context.Context, keep func(log []string) error) error
}

// precopyAsk asks a member to push its database's frozen files into Dir, and
// then the log of what it wrote meanwhile into LogDir, on the node whose
// server is at Addr and whose jsync side listens as Sync.
type precopyAsk struct {
	Dir, LogDir, Addr, Sync string
}

type precopyAnswer struct {
	Err  string
	Sent int64 // bytes that crossed the network
	// Files are the names in Dir of the files the member froze, and Bytes
	// their size together.
	Files []string
	Bytes int64
	// Segments is how many files of log are in LogDir, named by logName,
	// and LogBytes their size together.
	Segments int
	LogBytes int64
}

const (
	askOp = iota + 1
	answerOp
)

// errBusy is the answer of a member that is already giving a pre-copy. Each
// one has it read its whole store, and write it again if it is written to
// meanwhile.
const errBusy = "busy with another pre-copy"

// ServePrecopy registers src to answer pre-copy requests on its server. It
// gives one at a time.
//
// The node that asks is not a member; the request says where to push. Like
// everything else on the server, a request arrives on a connection that
// rpc25519 has authenticated, and that is all that is asked of it: whoever
// may connect to a member may be given what it holds.
func ServePrecopy(src Source) error {
	if src.Srv == nil || src.ID == "" || src.Begin == nil || src.End == nil || src.Names.Sync == "" || src.Names.Precopy == "" {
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

// give runs one round for the node at the other end of c: snapshot mode,
// the push of the frozen files, the end of snapshot mode, the push of the
// log.
func (src Source) give(ctx context.Context, c *rpc.Circuit, q precopyAsk, busy *atomic.Bool) (a precopyAnswer) {
	if q.Addr == "" || q.Sync == "" || !filepath.IsAbs(q.Dir) || !filepath.IsAbs(q.LogDir) ||
		filepath.Clean(q.Dir) == filepath.Clean(q.LogDir) {
		a.Err = "invalid pre-copy request"
		return
	}
	if !busy.CompareAndSwap(false, true) {
		a.Err = errBusy
		return
	}
	defer busy.Store(false)
	dir, files, err := src.Begin(ctx)
	if err != nil {
		a.Err = fmt.Sprintf("its database was not put into snapshot mode: %v", err)
		return
	}
	// Whatever becomes of the push, the database leaves snapshot mode. A log
	// that nobody is going to replay is removed.
	ended := false
	defer func() {
		if !ended {
			_ = src.End(context.Background(), RemoveLog)
		}
	}()
	// Beside the store, so on its filesystem: the frozen files get second
	// names here, and the log is moved here.
	scratch := filepath.Clean(dir) + snapshotMark + rpc.NewCryRandSuffix()
	if err = os.Mkdir(scratch, 0700); err != nil {
		a.Err = err.Error()
		return
	}
	defer os.RemoveAll(scratch)
	view := filepath.Join(scratch, viewDir)
	if a.Files, a.Bytes, err = viewOf(files, view); err == nil {
		err = roomToEnd(dir, a.Bytes)
	}
	if err != nil {
		a.Err = fmt.Sprintf("no pre-copy of its store: %v", err)
		return
	}
	frozen := a.Bytes
	a.Sent, err = src.push(ctx, c, q, view, q.Dir, func() error { return roomToEnd(dir, frozen) })
	if err != nil {
		a.Err = fmt.Sprintf("push of its database's files: %v", err)
		return
	}
	// Once the database has left snapshot mode it may write to those files
	// again; the names for them go first.
	os.RemoveAll(view)
	logs := filepath.Join(scratch, logDir)
	if err = os.Mkdir(logs, 0700); err == nil {
		ended = true
		err = src.End(ctx, func(log []string) (err error) {
			a.Segments, a.LogBytes, err = moveLog(log, logs)
			return err
		})
	}
	if err != nil {
		a.Err = fmt.Sprintf("its database did not leave snapshot mode: %v", err)
		return
	}
	sent, err := src.push(ctx, c, q, logs, q.LogDir, nil)
	a.Sent += sent
	if err != nil {
		a.Err = fmt.Sprintf("push of its log: %v", err)
	}
	return
}

// push sends the directory from into the directory to of the node that
// asked. The push is for whoever is at the other end of the circuit c, and
// ends with it. It also ends when room, if there is one, reports an error;
// that is then the error.
func (src Source) push(ctx context.Context, c *rpc.Circuit, q precopyAsk, from, to string, room func() error) (int64, error) {
	pushing, cancel := context.WithTimeout(ctx, Timeout)
	defer cancel()
	short := make(chan error, 1)
	go func() {
		var look <-chan time.Time
		if room != nil {
			tick := time.NewTicker(roomEvery)
			defer tick.Stop()
			look = tick.C
		}
		for {
			select {
			case <-c.Halt.ReqStop.Chan:
				cancel()
				return
			case <-pushing.Done():
				return
			case <-look:
				if err := room(); err != nil {
					short <- err
					cancel()
					return
				}
			}
		}
	}()
	sent, err := Push(pushing, src.Srv, src.Base, src.Names.Sync+src.ID, q.Sync, q.Addr, from, to)
	if err != nil {
		select {
		case err = <-short:
		default:
		}
	}
	return sent, err
}

// Giver is a member to ask for a pre-copy: its incarnation id and the URL
// of its rpc25519 server.
type Giver struct {
	ID, Addr string
}

// PrecopyConfig says when a node has pre-copied enough to join.
type PrecopyConfig struct {
	// Rounds bounds the number of rounds; zero means three. The first sends
	// the giver's whole store. A later one sends what differs from the
	// round before, and takes that much less time, so that its giver logs
	// less during it and less is left for the view change. Each has the
	// giver read its whole store, and write it once more if it was written
	// to meanwhile.
	Rounds int
	// Settle ends the pre-copy after a round during which the giver logged
	// no more than this many bytes: what the node holds is then that close
	// to what the giver holds, and another round would not bring it closer.
	// A giver that is not written to settles in the first. Zero means
	// 16 MiB.
	Settle int64
}

func (cfg PrecopyConfig) rounds() int {
	if cfg.Rounds > 0 {
		return cfg.Rounds
	}
	return 3
}

func (cfg PrecopyConfig) settle() int64 {
	if cfg.Settle <= 0 {
		return 16 << 20
	}
	return cfg.Settle
}

// PrecopyRound describes one round.
type PrecopyRound struct {
	From string // the giver's incarnation id
	Sent int64  // bytes that crossed the network, for the files and the log
	Took time.Duration
	// Files and Bytes are the files the giver froze, and their size.
	Files int
	Bytes int64
	// Segments and Log are the files of the log of what the giver wrote
	// while it pushed, and their size.
	Segments int
	Log      int64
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
	// Replay opens the database whose files are in dir, which are a copy of
	// the files a member froze, replays that member's log on it, and closes
	// it.
	Replay func(dir string, log []string) error
}

// Precopy brings the pre-copy beside t.Dir up to the store of one of givers,
// in rounds, until one settles (PrecopyConfig). It stays with the giver that
// answered: two members hold the same records in files that differ, so
// another member's directory is a poor continuation.
//
// A round that fails leaves the pre-copy of the round before. If no giver
// completes a round, Precopy says so and what earlier rounds brought stays.
func (t Taker) Precopy(ctx context.Context, givers []Giver, cfg PrecopyConfig) (stats PrecopyStats, err error) {
	if t.Srv == nil || t.ID == "" || t.Addr == "" || t.Names.Sync == "" || t.Names.Precopy == "" || t.Replay == nil || !filepath.IsAbs(t.Dir) {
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
	for len(stats.Rounds) < cfg.rounds() {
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
		if round.Log <= cfg.settle() {
			break
		}
	}
	return stats, nil
}

// maxSegments is more files of log than any giver has to push.
const maxSegments = 1 << 20

// round has g push its database's frozen files into a staging directory,
// and then its log into another. The staging directory starts as the
// pre-copy of the round before (or, the first time, as the store an earlier
// life of this node left, if any), so that only what differs is sent. The
// log is replayed on it, and it becomes the pre-copy.
func (t Taker) round(ctx context.Context, gate *Gate, dir string, g Giver) (round PrecopyRound, err error) {
	start := time.Now()
	round.From = g.ID
	staging := dir + stagingMark + rpc.NewCryRandSuffix()
	logs := dir + stagingMark + rpc.NewCryRandSuffix()
	if err = os.Mkdir(staging, 0700); err != nil {
		return round, err
	}
	defer func() {
		if err != nil {
			Discard(staging)
		}
	}()
	if err = os.Mkdir(logs, 0700); err != nil {
		return round, err
	}
	defer Discard(logs)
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
	a, err := t.ask(ctx, g, precopyAsk{Dir: staging, LogDir: logs, Addr: t.Addr, Sync: t.Names.Sync + t.ID})
	gate.Expect("")
	round.Sent, round.Files, round.Bytes, round.Segments, round.Log = a.Sent, len(a.Files), a.Bytes, a.Segments, a.LogBytes
	if err == nil && a.Err != "" {
		err = errors.New(a.Err)
	}
	if err != nil {
		return round, err
	}
	if a.Segments < 1 || a.Segments > maxSegments {
		return round, fmt.Errorf("the giver reports a log of %d files", a.Segments)
	}
	log := make([]string, a.Segments)
	for i := range log {
		log[i] = filepath.Join(logs, logName(i))
		if info, serr := os.Stat(log[i]); serr != nil || !info.Mode().IsRegular() {
			return round, fmt.Errorf("file %d of %d of the giver's log did not arrive", i+1, a.Segments)
		}
	}
	// What the database opens is the files the giver froze, no others, and
	// under no second name.
	if err = keepOnly(staging, a.Files); err != nil {
		return round, err
	}
	if err = unshare(staging, basis); err != nil {
		return round, err
	}
	if err = t.Replay(staging, log); err != nil {
		return round, fmt.Errorf("replaying the giver's log: %w", err)
	}
	// And what is kept is the database's files, without what YogaDB noted
	// beside them while it replayed.
	if err = keepOnly(staging, a.Files); err != nil {
		return round, err
	}
	if err = SetPrecopy(dir, staging, g.ID); err != nil {
		return round, err
	}
	round.Took = time.Since(start)
	return round, nil
}

// ask sends q to g over a client of its own and waits for the answer, which
// comes when both pushes are complete.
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
