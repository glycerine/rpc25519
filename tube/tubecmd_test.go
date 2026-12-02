package tube

import (
	"errors"
	"path/filepath"
	"testing"
	"time"
)

// The tube command reads a node's saved state before it starts the node, and
// tube -log and tube -a read it to print it. That reading opens the node's
// key-value store, and YogaDB admits one owner of a database directory at a
// time, in this process or in any other. These tests are about who holds
// the store when.

// savedReplica is a replica as an earlier run left it in dir: raft state at
// term 7 and a store with one row. It returns a node on that directory that
// has not been started, and the node of the earlier run.
func savedReplica(t *testing.T, dir string) (restarted, earlier *TubeNode) {
	t.Helper()
	newNode := func() *TubeNode {
		cfg := NewTubeConfigTest(1, t.Name(), false)
		cfg.NoDisk = false
		cfg.isTest = false // a node that starts as the tube command starts it
		cfg.DataDir = dir
		cfg.PeerServiceName = TUBE_REPLICA
		node := NewTubeNode("node_0", cfg)
		wal, err := node.cfg.newRaftWriteAheadLog(filepath.Join(dir, "tube.wal.msgp"), false)
		panicOn(err)
		node.wal = wal
		return node
	}
	earlier = newNode()
	st := earlier.newRaftState()
	st.CurrentTerm = 7
	mc := earlier.NewMemberConfig("tubecmd test")
	mc.ConfigTerm, mc.ConfigVersion, mc.IsCommitted = 1, 1, true
	mc.PeerNames.Set(earlier.name, &PeerDetail{Name: earlier.name, PeerID: "old_" + earlier.name, URL: "boot.blank"})
	st.MC = mc
	st.KVstore = newKVStore()
	earlier.state = st
	tkt := &Ticket{Table: "base", Key: "k", Val: Val("saved by the earlier run"), RaftLogEntryTm: time.Now()}
	if !earlier.kvstoreWrite(tkt, false, false) {
		t.Fatal("fixture write failed", tkt.Err)
	}
	saver, _, err := earlier.cfg.NewRaftStatePersistor(earlier.GetPersistorPath(), earlier, false)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := saver.save(st); err != nil {
		t.Fatal(err)
	}
	saver.close()
	panicOn(earlier.wal.close())
	return newNode(), earlier
}

// row reads the fixture's row from a node's store.
func savedRow(t *testing.T, node *TubeNode) string {
	t.Helper()
	v, _, err := node.state.KVStoreRead(&Ticket{}, "base", "k")
	if err != nil {
		t.Fatalf("the row saved by the earlier run cannot be read: %v", err)
	}
	return string(v)
}

// A replica restarts on what an earlier run saved. The tube command reads
// the saved state first and then starts the node, which opens the store
// itself. The node must find its store its own to open: if the command still
// held it, the node would start with its application marked as damaged, and
// wait for a peer to repair a store that nothing is wrong with.
func TestTubeCmdLetsGoOfTheStoreBeforeItStartsTheNode(t *testing.T) {
	node, earlier := savedReplica(t, t.TempDir())
	earlier.state.KVstore.Close() // the earlier run has ended

	// What RunTubeServiceMain does before it starts the node.
	state, release, err := node.cfg.OpenSavedState(node.GetPersistorPath(), node)
	if err != nil || state == nil || state.CurrentTerm != 7 || state.KVstore == nil {
		t.Fatalf("reading the saved state: %+v, %v", state, err)
	}
	if v, _, err := state.KVStoreRead(&Ticket{}, "base", "k"); err != nil || string(v) != "saved by the earlier run" {
		t.Fatalf("the saved store, as tube -log would print it: %q, %v", v, err)
	}
	release()
	release() // twice does no harm

	// What the node does when it starts.
	if err := node.onRestartRecoverPersistentRaftStateFromDisk(); err != nil {
		t.Fatal(err)
	}
	defer node.state.KVstore.Close()
	if fault := node.state.KVstore.parFault; fault != nil {
		t.Fatalf("the node started with its store marked as damaged: %v", fault)
	}
	if node.state.CurrentTerm != 7 || savedRow(t, node) != "saved by the earlier run" {
		t.Fatalf("the node started at term %d without what the earlier run saved", node.state.CurrentTerm)
	}
}

// tube -log and tube -a are pointed at the state of a node that is running.
// The node owns its store, so the store cannot be shown. The raft state, a
// file of its own, is shown all the same, the error says that the store was
// not opened and why, and the running node is not disturbed. Once the node
// has stopped, the same call shows the store.
func TestSavedStateOfARunningNodeIsReadWithoutItsStore(t *testing.T) {
	node, running := savedReplica(t, t.TempDir())
	path := node.GetPersistorPath()

	state, release, err := node.cfg.OpenSavedState(path, node)
	if !errors.Is(err, ErrStoreNotOpened) {
		t.Fatalf("reading the saved state of a running node: %v; want ErrStoreNotOpened", err)
	}
	if state == nil || state.CurrentTerm != 7 || state.MC == nil {
		t.Fatalf("the raft state of a running node was not read: %+v", state)
	}
	if state.KVstore != nil {
		t.Fatal("a second owner was given the store of a running node")
	}
	t.Logf("as reported: %v", err)
	_ = state.String() // what the two commands print of it
	release()

	// The running node still has its store, and reads it as before.
	if running.state.KVstore.db == nil {
		t.Fatal("looking at a running node's state closed its store")
	}
	if got := savedRow(t, running); got != "saved by the earlier run" {
		t.Fatalf("the running node reads %q", got)
	}

	// It stops. Its store can be shown now.
	running.state.KVstore.Close()
	state, release, err = node.cfg.OpenSavedState(path, node)
	defer release()
	if err != nil || state == nil || state.KVstore == nil {
		t.Fatalf("reading the saved state of a node that has stopped: %+v, %v", state, err)
	}
	if v, _, err := state.KVStoreRead(&Ticket{}, "base", "k"); err != nil || string(v) != "saved by the earlier run" {
		t.Fatalf("the store of the stopped node: %q, %v", v, err)
	}
}
