package hermes

import (
	"fmt"
	//"sort"
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"net"
	//"path/filepath"
	"sync/atomic"
	"time"

	"github.com/glycerine/blake3"
	"github.com/glycerine/idem"
	rpc "github.com/glycerine/rpc25519"
	"github.com/glycerine/rpc25519/tube"
)

var _ = bytes.Compare
var _ = blake3.New
var _ = binary.LittleEndian

// add invarient that cli... does
// eventually get their writes or reads acknowledged?
// b/c might timeout in a loop repeatedly if somebody
// else was the last writer/reader and so their
// request got overwritten.

//go:generate greenpack

// protocol table
// https://github.com/ease-lab/Hermes/blob/master/tla/protocol-actions.png

type Key string
type Val []byte

// timestamp
type TS struct {
	Version int64  `zid:"0"`
	CoordID string `zid:"1"`
}

func (ts *TS) String() string {
	return fmt.Sprintf(`TS{Version: %v, CoordID: %v}`,
		ts.Version, rpc.AliasDecode(ts.CoordID))
}

func (a *TS) Compare(b *TS) int {
	if a.Version < b.Version {
		return -1
	}
	if a.Version > b.Version {
		return 1
	}
	// INVAR: a.Version == b.Version
	if a.CoordID == b.CoordID {
		return 0
	}
	// INVAR: a.CoordID != b.CoordID

	// option: comment this out and comment in
	// the fairness variant below; slightly slower
	// but statistically fairer in terms of
	// who wins the version tie-breaking after each
	// version number increment.
	if false {
		// simpler, faster, less fair.
		if a.CoordID < b.CoordID {
			return -1
		} else {
			return 1
		}
	} else {
		// slightly slower, but more fair.

		// Per the paper discussion on fairness, we implement a
		// fairness concerned variant: a keyed crypto hash
		// of the CoordID using the version as the key.
		// At each version, the winner will be different,
		// but is still locally computable and globally consistent.
		//
		var key [32]byte
		binary.LittleEndian.PutUint64(key[:], uint64(a.Version))

		h := blake3.New(64, key[:])
		h.Write([]byte(a.CoordID))
		aHash := h.Sum(nil)
		h.Reset()
		h.Write([]byte(b.CoordID))
		bHash := h.Sum(nil)
		if bytes.Compare(aHash, bHash) <= 0 {
			return -1
		} else {
			return 1
		}
	}
}

type EpochVers struct {
	Epoch   int64 `zid:"0"`
	Version int64 `zid:"1"`
}

func (a *EpochVers) String() string {
	return fmt.Sprintf("{Epoch: %v, Version: %v}", a.Epoch, a.Version)
}

func (a *EpochVers) GT(b *EpochVers) bool {
	if a.Epoch > b.Epoch {
		return true
	}
	if a.Epoch < b.Epoch {
		return false
	}
	return a.Version > b.Version
}

func (a *EpochVers) GTE(b *EpochVers) bool {
	if a.Epoch > b.Epoch {
		return true
	}
	if a.Epoch < b.Epoch {
		return false
	}
	return a.Version >= b.Version
}
func (a *EpochVers) Equal(b *EpochVers) bool {
	return a.Epoch == b.Epoch && a.Version == b.Version
}

type INV struct {
	Key      Key       `zid:"0"`
	FromID   string    `zid:"1"` // methinks should correspond to TicketID
	EpochV   EpochVers `zid:"2"`
	TS       TS        `zid:"3"`
	IsRMW    bool      `zid:"4"`
	Val      Val       `zid:"5"`
	TicketID string    `zid:"6"` // methinks should correspond to FromID
}

type ACK struct {
	Key      Key       `zid:"0"`
	FromID   string    `zid:"1"`
	EpochV   EpochVers `zid:"2"`
	TS       TS        `zid:"3"`
	TicketID string    `zid:"4"`
}

type VALIDATE struct {
	Key      Key       `zid:"0"`
	FromID   string    `zid:"1"`
	EpochV   EpochVers `zid:"2"`
	TS       TS        `zid:"3"`
	TicketID string    `zid:"4"`
}

func (i *INV) String() string {
	return fmt.Sprintf(`INV{
         Key: %v,
      FromID: %v,
      EpochV: %v,
          TS: %v,
       IsRMW: %v,
         Val: %v,
    TicketID: %v,
}`, string(i.Key), rpc.AliasDecode(i.FromID), i.EpochV.String(),
		i.TS.String(), i.IsRMW, string(i.Val), i.TicketID)
}

func (a *ACK) String() string {
	return fmt.Sprintf(`ACK{
         Key: %v,
      FromID: %v,
      EpochV: %v,
          TS: %v,
    TicketID: %v,
}`, string(a.Key), rpc.AliasDecode(a.FromID), a.EpochV.String(),
		a.TS.String(),
		a.TicketID)
}

func (v *VALIDATE) String() string {
	return fmt.Sprintf(`VALIDATE{
         Key: %v,
      FromID: %v,
      EpochV: %v,
          TS: %v,
    TicketID: %v,
}`, string(v.Key), rpc.AliasDecode(v.FromID), v.EpochV.String(),
		v.TS.String(),
		v.TicketID)
}

const (
	INVmsg      int = 201
	VALIDATEmsg int = 202
	ACKmsg      int = 203
)

func init() {
	rpc.FragOpRegister(INVmsg, "INVmsg")
	rpc.FragOpRegister(VALIDATEmsg, "VALIDATEmsg")
	rpc.FragOpRegister(ACKmsg, "ACKmsg")
}

// also resets mlt on the pendingUpdate.
func (s *HermesNode) actionAbRecordPending(tkt *HermesTicket) {
	if s == nil {
		panic("why is s our *HermesNode nil?")
	}
	if tkt == nil {
		panic("why is tkt nil?")
	}
	//vv("%v top of actionAbRecordPending(tkt='%v')", s.me, tkt)
	if tkt == nil || tkt.keym == nil {
		if !tkt.PseudoTicketForAckAccum {
			panicf("tkt.keym was nil where? tkt='%v'", tkt)
		}
	}
	//vv("%v top of actionAbRecordPending: (keym='%v', op='%v', val='%v', fromID='%v')", s.me, tkt.keym, tkt.Op, string(tkt.Val), rpc.AliasDecode(tkt.FromID))

	// buffer Op
	messageLossTimeout := time.Now().Add(s.cfg.MessageLossTimeout)

	// we might have an existing entry we should just be
	// updating, rather than adding to the timeoutPQ.
	item, ok := s.tkt2item[tkt.TicketID]
	if ok {
		if item.tkt != tkt {
			panic("internal logic error, item.value must equal tkt")
		}
		if item.tkt.PseudoTicketForAckAccum {
			// do these count?? is what we are having problem with.
		}
		//vv("%v actionAbRecordPending is updating deadline in pq, not adding anew, for tkt='%v'", s.me, tkt)
		item.tkt.messageLossTimeout = messageLossTimeout
		// will delete and re-add item from timeoutPQ.
		err := s.timeoutPQ.update(item, tkt, messageLossTimeout) // panic: error on pqTime.update(): item not found!
		if err != nil {
			//vv("queried s.tkt2item[tkt.TicketID='%v'] -> item.priority='%v' but then not item not found in s.timeoutPQ, err = '%v'", tkt.TicketID, item.priority, err)
			//panic("how to fix?")
			// just add it? works for 008 hermes_test
			//item2 := s.timeoutPQ.add(messageLossTimeout, tkt)
			//return
			// thinking again:
			// better to delete and re-add to get tkt2item, key2items all updated
			s.deleteTicket(tkt.TicketID, tkt.Op == WRITE || tkt.Op == RMW)
			// fall through to add below
		} else {
			//vv("%v actionAbRecordPending after updating deadline, tkt='%v'", s.me, item.tkt)
			return
		}
	}

	tkt.messageLossTimeout = messageLossTimeout
	item = s.timeoutPQ.add(messageLossTimeout, tkt)

	// _only_ write to tkt2item at the moment. key2item and timeoutPQ are also set
	// in this execution path.
	s.tkt2item[tkt.TicketID] = item
	prior, ok := s.key2items[tkt.Key]
	if !ok {
		prior = &pqitems{}
		s.key2items[tkt.Key] = prior
	}
	prior.slc = append(prior.slc, item) // and item can be used to update/delete from pq
	//s.buffered = append(s.buffered, item)
}

// must be called _before_ actionI() b/c actionI() will overwrite
// the LastWriterID (and thus not let us save any messages/return early).
func (s *HermesNode) releaseDiscardedWriter(keym *KeyMeta) {
	// optimization: release any prior waiting lastWriter...
	// "The Transient state indicates a coordinator with a
	// pending write that got invalidated. While not required,
	// the Transient state is useful for tracking when
	// the coordinator's original write completes,
	// hence allowing the coordinator
	// to notify the client of the write's completion." (p205-6 footnote 7)

	// "[O1] Eliminating unnecessary validations When the
	// coordinator of a write gathers all of its ACKs but discovers a
	// concurrent write to the same key with a higher timestamp
	// (i.e., was in the transient sInvalidWR state), it does not need to broadcast VAL
	// messages (Coordinator_VAL), thus saving valuable network bandwidth.

	// Me: since the transition into InvalidWR blows away
	// the old TS with a newer one, the acks would just be
	// dropped and the VAL would never be sent for a write.
	// But how about an interrupted replay (recovery action?)
	// Hmm...

	if keym.LastWriterID == "" {
		return
	}
	pqitems, ok := s.key2items[keym.Key]
	if !ok {
		return
	}
	for _, it := range pqitems.slc {
		tkt2 := it.tkt
		// we only release blocked writers because blocked
		// readers can still complete when the new value is fully ACKed.
		if (tkt2.Op == WRITE || tkt2.Op == RMW) && tkt2.FromID == keym.LastWriterID {
			if 0 == keym.TS.Compare(&tkt2.TS) {

				// great, we have our useless write in progress
				// that we can discard.

				s.deleteTicket(tkt2.TicketID, true)
				//vv("%v actionI optimization to release discarded writer is about to tkt.Done.Close() on tkt='%v'", s.me, tkt2.String())
				tkt2.Err = ErrOverWrit
				tkt2.Done.Close()
				// in-flight ACKs will just be discarded, since
				// the TS is about to advance to the new one from
				// the over-writing INV.
			}
		}
	}
}

func (s *HermesNode) actionI(inv *INV, keym *KeyMeta) {
	if inv.FromID == s.PeerID {
		panic("should never happen, sending an inv to ourselves")
	}
	// "...the follower transitions the key
	// to the Invalid state and updates the key’s local timestamp
	// (both its version and cid) and value."

	// updateTS & last writer ID"
	keym.TS = inv.TS
	keym.Val = inv.Val
	keym.LastWriterID = inv.FromID
	keym.IsRMW = inv.IsRMW

	if s.o3Enabled() {
		tkt := s.bindO3Ticket(inv, keym)
		if keym.State != sValid {
			s.tryO3Complete(tkt, keym)
		}
	}
}

func (s *HermesNode) bindO3Ticket(inv *INV, keym *KeyMeta) *HermesTicket {
	if inv == nil || keym == nil || !s.o3Enabled() {
		return nil
	}
	tkt, ok := s.getTicket(inv.TicketID)
	if !ok {
		op := WRITE
		if inv.IsRMW {
			op = RMW
		}
		tkt = s.NewHermesTicket(op, keym.Key, nil, inv.FromID, 0)
		tkt.TicketID = inv.TicketID
		tkt.PseudoTicketForAckAccum = true
		tkt.TS = keym.TS
		tkt.Val = keym.Val
		tkt.keym = keym
		s.actionAbRecordPending(tkt)
	} else if tkt.PseudoTicketForAckAccum {
		tkt.TS = keym.TS
		tkt.Val = keym.Val
		tkt.keym = keym
		if inv.IsRMW {
			tkt.Op = RMW
		}
	}
	if tkt.PseudoTicketForAckAccum {
		tkt.ackVector[inv.FromID] = true
	}
	return tkt
}

func (s *HermesNode) tryO3Complete(tkt *HermesTicket, keym *KeyMeta) bool {
	if !s.o3Enabled() || tkt == nil || keym == nil || !tkt.PseudoTicketForAckAccum {
		return false
	}
	if keym.State == sValid {
		s.deleteTicket(tkt.TicketID, false)
		return true
	}
	if tkt.TS.Compare(&keym.TS) != 0 {
		return false
	}
	if tkt.keym != keym {
		return false
	}
	if s.pendingTicketConflicts(tkt) {
		s.deleteTicket(tkt.TicketID, false)
		return true
	}
	if !s.ackSetCoversLiveMembers(tkt) {
		return false
	}
	keym.State = sValid
	if keym.IsRMW {
		tkt.Op = RMW
	} else {
		tkt.Op = WRITE
	}
	s.recordCompletedTicket(tkt)
	s.deleteTicket(tkt.TicketID, false)
	s.drainValidKeyWaiters(keym)
	return true
}

// only called by write requests.
func (s *HermesNode) actionW(tkt *HermesTicket, key Key, keym *KeyMeta, val Val, fromID string, isRMW bool) {

	// "Coord_TS: When a coordinator issues an update, the version of
	// the logical timestamp is incremented by one if the update
	// is an RMW and by two if it is a write."
	if !isRMW {
		keym.TS.Version++
	}

	// TS++
	keym.TS.Version++
	keym.TS.CoordID = s.PeerID // we are the coordinator
	// update last writer ID
	keym.LastWriterID = fromID
	tkt.TS = keym.TS // must update version on tkt too, as it caches/communicates TS.

	// reset ack bitmap
	tkt.ackVector = make(map[string]bool)
	tkt.ackVector[s.PeerID] = true
}

// actionBR "buffer the read" is only called when the coordinator has failed.
// Calls actionAbRecordPending(tkt) so it resets mlt on the pendingUpdate
// as well as clearing the ackVector.
func (s *HermesNode) actionBR(tkt *HermesTicket) {
	// "buffer the read, same as actionW, but without incrementing TS"

	s.actionAbRecordPending(tkt)

	// reset ack bitmap
	tkt.ackVector = make(map[string]bool)
	tkt.ackVector[s.PeerID] = true
}

func (s *HermesNode) anyWritesInProgressFor(key Key) (writers, readers []*HermesTicket) {
	items, ok := s.key2items[key]
	if !ok {
		return // false, nil
	}
	for _, it := range items.slc {
		tkt := it.tkt
		if tkt.Op == WRITE || tkt.Op == RMW {
			writers = append(writers, tkt)
		} else {
			readers = append(readers, tkt)
		}
	}
	return
}

// PRE: ack.TS.Compare(&keym.TS) == 0,
// so we know this ack is for the most recent
// write
func (s *HermesNode) actionLA(ack *ACK, keym *KeyMeta) (isLast, isWrite bool, tkt *HermesTicket) {
	//vv("%v top of actionLA, ack='%v'; keym='%v'", s.me, ack, keym)
	// set bit in ack bitmap

	// find the pending update
	item, ok := s.tkt2item[ack.TicketID]
	if !ok {
		if s.o3Enabled() {
		} else {
			panic(fmt.Sprintf("what here? we are in actionLA(): why is not ack.TicketID='%v' found in our tkt2item index, at node '%v'; the ACK='%v'; tkt2item='%#v'", ack.TicketID, s.me, ack, s.tkt2item))
		}
	} else {
		tkt = item.tkt
	}
	tkt.ackVector[ack.FromID] = true

	if s.o3Enabled() {
		// the initial INV counts as the ACK from the coordinator.
		isLast = len(tkt.ackVector)+1 >= s.cfg.ReplicationDegree-1
	} else {
		isLast = len(tkt.ackVector) == s.cfg.ReplicationDegree-1
	}
	isWrite = tkt.Op == WRITE || tkt.Op == RMW
	//vv("%v actionLA() returning isLast = %v; isWrite = '%v'; len(tkt.ackVector)='%v'; ReplicationDegree-1='%v'", s.me, isLast, isWrite, len(tkt.ackVector), s.cfg.ReplicationDegree-1)
	return
}

// resume read: keym.key is valid (or not if recoverying)
func (s *HermesNode) actionRR(keym *KeyMeta, ticketID string) {
	tkt := s.deleteTicket(ticketID, false)
	if tkt != nil {
		//vv("%v actionRR about to tkt.Done.Close() on tkt='%v'", s.me, tkt.String())
		// we can finally apply the value.
		tkt.Val = keym.Val
		tkt.TS = keym.TS
		tkt.Done.Close()

		if s.nextWakeTicket == tkt {
			s.nextWakeTicket = nil
			s.nextWakeCh = nil
			s.nextWake = time.Time{}
			s.setWakeup()
		}
	}
	// any other reads for this key need resuming?
	s.unblockReadsFor(keym)
}

// per key meta data
type KeyMeta struct {
	Key      Key  `zid:"0"`
	TS       TS   `zid:"1"`
	IsRMW    bool `zid:"2"` // accommodates update-replays.
	ParentTS TS   `msg:"-"`

	// an int: sValid, sInvalid, sWrite, sReplay, sInvalidWR
	State        HermesKeyState `zid:"3"`
	LastWriterID string         `zid:"4"`
	Val          Val            `zid:"5"`
}

func (k *KeyMeta) String() (s string) {
	return fmt.Sprintf(`KeyMeta{
	Key         : %v,
	TS          : %v,
	IsRMW       : %v,
	State       : %v,
	LastWriterID: %v,
	Val         : %v,
}
`, string(k.Key), k.TS.String(), k.IsRMW,
		stateString(k.State), rpc.AliasDecode(k.LastWriterID), string(k.Val))
}

type pqitems struct {
	slc []*pqTimeItem
}

var ErrKeyNotFound = fmt.Errorf("error key not found")
var ErrShutDown = fmt.Errorf("error shutting down")
var ErrTimeOut = fmt.Errorf("error timeout")
var ErrOverWrit = fmt.Errorf("error write was over-written by a higher TS write")
var ErrAbortRMW = fmt.Errorf("error RMW was aborted by a higher TS write")
var ErrNoOperatingLease = fmt.Errorf("error no valid operating membership lease")

func (s *HermesNode) bcastInval(key Key, inv *INV) {
	//vv("%v top of bcastInval: inv: '%v'", s.me, inv)
	if s.MyPeer == nil {
		s.sentINVs = append(s.sentINVs, inv)
		return
	}

	frag := s.MyPeer.NewFragment()
	bts, err := inv.MarshalMsg(nil)
	panicOn(err)
	frag.Payload = bts
	frag.FragOp = INVmsg
	frag.FragSubject = "INVmsg"
	j := 0
	left := len(s.ckt) - 1
	for id, ckt := range s.ckt {
		_ = id
		err = s.SendOneWay(ckt, frag, -1, left)
		left--
		_ = err // don't panic on halting
		//panicOn(err)
		if err == nil {
			//vv("%v sent INV (j=%v of %v) to id='%v'; INV='%v", s.me, j, len(s.ckt), rpc.AliasDecode(id), inv)
		}
		j++
	}
}

func (s *HermesNode) sendLocalInvalidation(to string, keym *KeyMeta) {
	inv := &INV{
		Key:      keym.Key,
		FromID:   s.PeerID,
		EpochV:   s.EpochV,
		TS:       keym.TS,
		IsRMW:    keym.IsRMW,
		Val:      keym.Val,
		TicketID: rpc.NewCallID(""),
	}
	if s.MyPeer == nil {
		s.sentINVs = append(s.sentINVs, inv)
		return
	}
	ckt, ok := s.ckt[to]
	if !ok {
		return
	}
	frag := s.MyPeer.NewFragment()
	bts, err := inv.MarshalMsg(nil)
	panicOn(err)
	frag.Payload = bts
	frag.FragOp = INVmsg
	frag.FragSubject = "INVmsg"
	_ = s.SendOneWay(ckt, frag, -1, 0)
}

/* modified ack() instead.
func (s *HermesNode) bcastAck(ack *ACK) {
	vv("%v top of bcastAck(ack='%v')", s.me, ack)
	frag := s.MyPeer.U.NewFragment()
	bts, err := ack.MarshalMsg(nil)
	panicOn(err)
	frag.Payload = bts
	frag.FragOp = ACKmsg
    left := len(s.ckt) - 1
	for id, ckt := range s.ckt {
		_ = id
		err = s.SendOneWay(ckt, frag, -1, left)
        left--
		_ = err // don't panic on halting.
		if err != nil {
			alwaysPrintf("non nil error '%v' on bcast/sending ACKmsg", err)
		}
	}
}
*/

func (s *HermesNode) bcastValid(valid *VALIDATE) {
	//vv("%v top of bcastValid(valid='%v')", s.me, valid)
	if s.MyPeer == nil {
		s.sentVALIDATEs = append(s.sentVALIDATEs, valid)
		return
	}
	frag := s.MyPeer.NewFragment()
	bts, err := valid.MarshalMsg(nil)
	panicOn(err)
	frag.Payload = bts
	frag.FragOp = VALIDATEmsg
	frag.FragSubject = "VALIDATEmsg"
	left := len(s.ckt) - 1
	for id, ckt := range s.ckt {
		_ = id
		err = s.SendOneWay(ckt, frag, -1, left)
		left--
		_ = err // don't panic on halting.
		if err != nil {
			alwaysPrintf("non nil error '%v' on sending VALIDATEmsg", err)
		}
	}
}

// "A read request is serviced on an operational replica
// (i.e., one with an RM lease) by returning the local value of
// the requested key if it is in the Valid state.
// If the key is in any other state, the request is stalled."
func (s *HermesNode) readReq(tkt *HermesTicket) (val Val, err error) {
	key := tkt.Key
	//readFromID := tkt.FromID

	//vv("%v readReq(key='%v', readFromID='%v', waitForValid='%v')", s.me, string(key), rpc.AliasDecode(tkt.FromID), tkt.waitForValid)
	var ok bool
	var keym *KeyMeta
	defer func() {
		//vv("%v readReq returning(key='%v', readFromID='%v'): val='%v'; err='%v'; keym='%v'", s.me, string(key), rpc.AliasDecode(tkt.FromID), string(val), err, keym)

		//vv("if we aren't finished, get a wake up call to check for follower failure.")
		if !tkt.Done.IsClosed() {
			s.setWakeup()
		}
	}()

	keym, ok = s.store[key]
	if !ok {
		// are we a single node?
		if s.cfg.ReplicationDegree == 1 {
			// certainly.
			tkt.Err = ErrKeyNotFound
			tkt.Done.Close()
			return nil, tkt.Err
		}
		// Q: how to have the client tell us they want to wait for it?
		// A: that is what tkt.waitForValid is for
		if tkt.waitForValid < 0 {
			// they did not want to wait
			tkt.Err = ErrKeyNotFound
			tkt.Done.Close()
			return nil, tkt.Err
		}

		// first read of unknown key. make its keym
		//vv("%v: first read of unknown key '%v'", s.me, string(key))
		keym = &KeyMeta{
			Key: key,
			//val: tkt.Val, // this is a read, not a write.
			State: sInvalid,
			TS: TS{
				//Version: vers, // leave at 0.
				CoordID: s.PeerID,
			},
			// this is a read. Why are we setting LastWriterID?
			LastWriterID: tkt.FromID,
		}
		s.store[key] = keym
	}
	tkt.keym = keym
	tkt.TS = keym.TS

	switch keym.State {
	case sValid:
		// complete read request
		//vv("%v sees sValid: complete read request (key='%v', readFromID='%v')", s.me, string(key), rpc.AliasDecode(tkt.FromID))
		//s.completeRead(keym, tkt)
		s.unblockReadsFor(keym)
		tkt.Val = keym.Val
		tkt.TS = keym.TS
		tkt.Done.Close()

		return keym.Val, nil
	case sInvalid:
		//vv("%v sees sInvalid: (key='%v', readFromID='%v')", s.me, string(key), rpc.AliasDecode(readFromID))

		now := time.Now()
		coordFailed := !tkt.messageLossTimeout.IsZero() && now.After(tkt.messageLossTimeout)

		//vv("%v sees coordFailed = '%v'", s.me, coordFailed)
		if coordFailed {
			// buffer the read, "same as actionW, but without incrementing TS"
			s.actionBR(tkt)
			keym.State = sReplay
			invalidation := &INV{
				TicketID: tkt.TicketID,
				Key:      key,
				Val:      keym.Val,
				TS:       keym.TS,
				EpochV:   s.EpochV,
				FromID:   s.PeerID, // should we be using keym.TS.CoordID ? tkt.FromID ?
			}
			s.bcastInval(key, invalidation)

		} else {
			s.actionAbRecordPending(tkt) // buffer the read
		}
	case sInvalidWR, sWrite, sReplay:
		s.actionAbRecordPending(tkt) // buffer the read
	}
	return
}

// [Section 3.1, Overview] "From the perspective of the coordinator,
// once all ACKs are received, it is safe to respond to a client
// because at this point, the write is guaranteed to be visible
// to all live replicas, and any future read cannot return the
// old value (i.e., the write is committed – Figure 2b)."
//
// So we want to pause until we get all the acks back.
func (s *HermesNode) writeReq(tkt *HermesTicket) {
	//vv("top of writeReq. key='%v'; val='%v'; writeFromID='%v'", string(tkt.Key), string(tkt.Val), rpc.AliasDecode(tkt.FromID))
	// we (s.PeerID) are the coordinator for this write!
	//
	// "A coordinator node issues a write to a key only if it is in
	//the Valid state; otherwise the write is stalled. To issue and
	//complete a write, the coordinator node:
	//• Coord_TS: Updates the key’s local timestamp by incrementing its
	//version and appending its node id as the cid, and assigns
	//this new timestamp to the write.
	//• Coord_INV: Promptly broadcasts an INV message consisting of
	//the key, the new timestamp (TS) and the value to all replicas and transitions the key to the Write state, whilst applying the new value locally.
	//• Coord_ACK: Once the coordinator receives ACKs from all the live
	//replicas, the write is completed by transitioning the key to
	//the Valid state (Invalid state if the key was in Trans state7).
	//
	// 7 The transitional state sInvalidWR indicates a coordinator
	// with a pending write that got
	// invalidated. While not required, the transitional state
	// is useful for tracking when
	// the coordinator’s original write completes, hence allowing the coordinator
	// to notify the client of the write’s completion."

	key := tkt.Key
	val := tkt.Val
	keym, ok := s.store[key]
	if !ok {
		if tkt.Op == RMW {
			tkt.Err = ErrKeyNotFound
			tkt.Done.Close()
			return
		}
		//vv("%v writeReq: no update, just a new key/value pair", s.me)
		keym = &KeyMeta{
			Key: key,
			Val: tkt.Val, // apply write locally
			//state: sWrite,
			State: sInvalid,
			TS: TS{
				//Version: vers, // leave at 0.
				CoordID: s.PeerID, // we are the coordinator for this write
			},
			LastWriterID: tkt.FromID,
			IsRMW:        tkt.Op == RMW,
		}
		s.store[key] = keym
		tkt.TS = keym.TS

		// are we a single node?
		if s.cfg.ReplicationDegree == 1 {
			//vv("single node writing, set to valid immeditely key='%v', val='%v'", key, string(tkt.Val))
			// above to avoid double fsync: keym.State = sValid
			keym.State = sValid
			tkt.Done.Close()
			return
		}
	}
	//vv("%v writeReq starting state keym = '%v'", s.me, keym)
	tkt.keym = keym
	tkt.TS = keym.TS

	if tkt.Op == RMW {
		if keym.State != sValid {
			s.actionAbRecordPending(tkt)
			return
		}
		if tkt.RMWFunc == nil {
			tkt.Err = fmt.Errorf("nil ReadModifyWrite update function")
			tkt.Done.Close()
			return
		}
		tkt.Val = tkt.RMWFunc(append(Val(nil), keym.Val...))
		val = tkt.Val
	}

	// check for message loss after messageLossTimeout.
	// the s.actionAbRecordPending(tkt) below will set tkt.messageLossTimeout
	defer s.setWakeup()

	// we are in writeReq
	switch keym.State {
	case sValid, sInvalid:
		parentTS := keym.TS
		// "writes in invalid state are also supported as an optimization" -- Hermes.tla
		// must be tkt.FromID here, so we can tell early on
		// if their write is finished by being overwritten
		// by another; so tkt.FromID will be stored in LastWriterID.
		s.actionW(tkt, key, keym, val, tkt.FromID, tkt.Op == RMW)
		keym.ParentTS = parentTS
		keym.IsRMW = tkt.Op == RMW
		keym.Val = val // apply write locally

		// only write or rmw puts us into the sWrite state,
		// and seeing this state also means that we are on the Coordinator
		// for this write, not the follower.
		keym.State = sWrite
		if s.cfg.ReplicationDegree == 1 {
			keym.State = sValid
			tkt.Done.Close()
			s.drainValidKeyWaiters(keym)
			return
		}
		invalidation := &INV{
			TicketID: tkt.TicketID,
			FromID:   s.PeerID,
			Key:      key,
			Val:      val,
			TS:       keym.TS,
			EpochV:   s.EpochV,
			//IsRMW:    false,
			IsRMW: tkt.Op == RMW,
		}

		// "Note that the coordinator waits for ACKs only from the live
		// replicas as indicated in the membership variable. If a
		// follower fails after an INV has been sent, the coordinator waits
		// for the ACK from the failed node until the membership is
		// reliably updated (after the node is detected as failed and the
		// membership lease expires – §2.4). Once the coordinator is
		// not missing any more ACKs, it can safely continue the write
		// [jea: by sending the VALIDATE message]."

		// jea: I added this based on 3.4
		// "To detect the loss of an INV or
		// ACK for a particular write, the coordinator of the write resets
		// the request's messageLossTimeout once it broadcasts INV messages. If the mlt
		// of a key is exceeded before its write completion, then the
		// coordinator suspects a potential message loss and resets the
		// request's mlt before retransmitting the write’s INV broadcast."

		// so it seems to me we must queue our tkt.
		s.actionAbRecordPending(tkt)

		s.bcastInval(key, invalidation)

	case sInvalidWR, sWrite, sReplay:
		s.actionAbRecordPending(tkt)
	}
	// end of writeReq
}

/*
// "Read-Modify-Writes (RMWs) in Hermes may abort (§3.6)."
// Membership-based protocols are supported by a reliable
membership (RM) [54], typically based on Vertical Paxos [67].
Vertical Paxos uses a majority-based protocol to reliably
maintain a stable membership of live nodes [96] (i.e., as
in virtual synchrony [18]), which is guarded by leases. Informally,
nodes in Vertical Paxos locally store a lease, a membership
variable and an epoch_id. Nodes are operational as long as
their lease is valid.

Messages are tagged with the epoch_id
of the sender at the time of message creation, and a receiver
drops any message tagged with a different epoch_id than its
local epoch_id.

The membership variable establishes the set
of live nodes, which allows for efficient execution of reads
and writes on any node with a valid lease. During failure-free
operation, membership leases are regularly renewed. When
a failure is suspected, the membership variable is updated
reliably (and epoch_id is incremented) through a majority
based protocol but only after the expiration of leases. This
circumvents potential false-positives of unreliable failure
detection and maintains safety under network partitions
(§3.4). Simply put, updating the membership variable only
after lease expiration ensures that unresponsive nodes have
stopped serving requests before they are removed from the
membership and new requests complete only amongst the
remaining live nodes of the updated membership group.

Section 3:
"Hermes is a reliable membership-based broadcasting protocol..."

End of Section 3.1:
"As a membership-based protocol, Hermes is aided by RM to
provide a stable group membership of live nodes in the
face of failures and network partitions."

Resilience to network faults and RMWs are described in §3.4 and §3.6, respectively.

func (s *HermesNode) readModifyWriteReq(key Key, val Val, fromID string) {

    keym, ok := s.store[key]
	if !ok {
		// no update, just a new key/value pair. Q: treat as valid?
		keym = &KeyMeta{
            IsRMW: true,
			key:   key,
			val:   val,
			state: sInvalid,
			TS: TS{
				//Version: vers,
				CoordID: s.PeerID, // Q: are we the coordinator?
			},
		}
	}
	switch keym.State {
	case sValid, sInvalid:
		s.actionW(tkt, key, keym, val, tkt.FromID, tkt.IsRMW)
		keym.State = sWrite
		invalidation := &INV{Key: key, Val: val, TS: keym.TS, EpochV: s.EpochV, IsRMW: true}
		s.bcastInval(key, invalidation)
	case sInvalidWR, sWrite, sReplay:
		s.actionAbRecordPending(keym, writer, val, fromID)
	}

}
*/

// initially we see alot more replays happening with this on.
var useBcastAckOptimization = true // 004 hung w/o nextWake
//var useBcastAckOptimization = false

func (s *HermesNode) ack(inv *INV) {
	//vv("%v top of ack(inv:'%v')", s.me, inv)
	// "F_ACK: Irrespective of the result of the
	// timestamp comparison, a follower always
	// responds with an ACK containing
	// the same timestamp as that in the INV
	// message of the write."
	a := &ACK{
		FromID:   s.PeerID, // this has to be us, so the ackVector can see all the different ACKers.
		Key:      inv.Key,
		TS:       inv.TS,
		EpochV:   s.EpochV,
		TicketID: inv.TicketID,
	}
	if s.MyPeer == nil {
		s.sentACKs = append(s.sentACKs, a)
		return
	}
	frag := s.MyPeer.NewFragment()
	bts, err := a.MarshalMsg(nil)
	panicOn(err)
	frag.Payload = bts
	frag.FragOp = ACKmsg
	frag.FragSubject = "ACKmsg"

	if s.o3Enabled() {
		// [O3] Reducing blocking latency In the failure-free case,
		// and during a write to a key, followers block reads to that
		// key for up to a round-trip (§3.1). This blocking latency can
		// be reduced to a half round-trip if followers broadcast ACKs
		// to all replicas instead of just responding to the coordinator
		// of the write (FACK). Once all ACKs have been received by a
		// follower, it can service the reads to that key without waiting
		// for the VAL message. While this optimization increases the
		// number of ACKs, the actual bandwidth cost is minimal as
		// ACK messages have a small constant size. The bandwidth
		// cost is further offset by avoiding the need to broadcast VAL
		// messages. Thus, under the typical small replication degrees,
		// this optimization comes at negligible cost in bandwidth.
		left := len(s.ckt) - 1
		for id, ckt := range s.ckt {
			_ = id
			err = s.SendOneWay(ckt, frag, -1, left)
			left--
			_ = err // don't panic on halting.
			if err != nil {
				alwaysPrintf("non nil error '%v' on bcast/sending ACKmsg to '%v'", err, id)
			}
		}
	} else {

		ckt, ok := s.ckt[inv.FromID]
		if !ok {
			panic(fmt.Sprintf("at '%v', no ckt avail for '%v'", s.me, rpc.AliasDecode(inv.FromID)))
		}
		_, err = ckt.SendOneWay(frag, -1, 0)
		_ = err // don't panic on halting
	}
}

func (s *HermesNode) SendOneWay(ckt *rpc.Circuit, frag *rpc.Fragment, errWriteDur time.Duration, keepFragIfPositive int) (err error) {
	npay := len(frag.Payload)
	if npay > rpc.UserMaxPayload {
		panicf("npay(%v) > rpc.UserMaxPayload(%v) cannot send this large a message! frag.FragSubject='%v'; frag.FragOp='%v'", npay, rpc.UserMaxPayload, frag.FragSubject, frag.FragOp)
	}
	var anew bool
	anew, err = ckt.SendOneWay(frag, errWriteDur, keepFragIfPositive)
	_ = anew
	if err != nil {
		alwaysPrintf("%v SendOneWay: non nil error on '%v': '%v'; ckt.RemotePeerName='%v'; is ckt.Context live: %v; caller(0) = '%v'; caller(1) = '%v'; fileLine(2)='%v'; fileLine(3)='%v'", s.me, frag.FragSubject, err, ckt.RemotePeerName, ctxLive(ckt.Context), caller(0), caller(1), fileLine(2), fileLine(3))
		//if s.wasConnRefused(err, ckt) {
		//	return
		//}
	}
	return
}

// received by followers
func (s *HermesNode) recvInvalidate(inv *INV) (err error) {

	// Already implemented in Start() filtering, so won't
	// be delivered here.
	// "During this transition period, any live follower that has
	// not yet received the latest m-update will simply drop the
	// INV messages, because those messages are tagged with an
	// epoch_id greater than the follower’s local epoch_id."
	// => not needed, but we will assert it.
	if inv.EpochV != s.EpochV {
		panicf("should never happen that inv.EpochV(%v) != s.EpochV(%v) here", inv.EpochV, s.EpochV)
	}

	key := inv.Key
	keym, ok := s.store[key]
	createdKey := false
	//vv("%v top of recvInvalidate, inv:'%v'; ok='%v' (false => make new keym)", s.me, inv, ok)
	if !ok {
		// this does the same as actionI()
		keym = &KeyMeta{
			Key:          key,
			Val:          inv.Val,
			TS:           inv.TS, // save for replay on recovery.
			LastWriterID: inv.FromID,
			IsRMW:        inv.IsRMW,
			State:        sInvalid,
		}
		s.store[key] = keym
		createdKey = true
		// we could just s.ack(inv) and return, but instead we
		// do a little bit of redundant work below to keep
		// the code paths uniform and more easily debugable.
	}

	// "• F_INV: Upon receiving an INV message, a follower compares
	// the timestamp from the incoming message to its local
	// timestamp of the key. If the received timestamp is higher
	// than the local timestamp, the follower transitions the key
	// to the Invalid state (Transient [sInvalidWR] state if the key was in the Write
	// or the Replay state) and updates the key's local timestamp
	// (both its version and cid) and value.
	//
	// • F_ACK: Irrespective of the result of the timestamp comparison,
	// a follower always responds with an ACK containing
	// the same timestamp as that in the INV message of the write."

	compare := inv.TS.Compare(&keym.TS)
	//vv("%v recvInvalidate compare = %v; keym.State = '%v'", s.me, compare, stateString(keym.State))

	if inv.IsRMW {
		if compare < 0 {
			// Section 3.6:
			// stale RMW invalidations are not ACKed. The receiver replies
			// with its local invalidation so the stale coordinator aborts.
			s.sendLocalInvalidation(inv.FromID, keym)
			return nil
		}
	}

	if compare == 0 {
		s.ack(inv)
		if createdKey || s.o3Enabled() {
			tkt := s.bindO3Ticket(inv, keym)
			s.tryO3Complete(tkt, keym)
		}
		return nil
	}

	if keym.State != sValid {

		// "• Coord_RMW-abort: In contrast to non-conflicting writes, an RMW
		// with pending ACKs is aborted if its coordinator receives
		// an INV to the same key with a higher timestamp." (either Write OR RMW).
		//
		// me: pending ACKs means we are in any state except sValid.
		//
		// Section 3.6:
		// For this reason, an RMW update in Hermes is executed
		// similarly to a write, but it is conflicting. Hermes may abort
		// an RMW which is concurrently executed with another update
		// operation (either a write or another RMW) to the same key.
		//    Hermes commits an RMW if and only if the RMW has the
		// highest timestamp amongst any concurrent updates to that
		// key. Moreover, it purposefully assigns higher timestamps
		// to writes compared to their concurrent RMWs. As a result,
		// any write racing with an RMW to a given key is guaranteed
		// to have a higher timestamp, thus safely aborting the RMW.
		//   Meanwhile, if only RMW updates are racing, the RMW with
		// the highest node id will commit, and the rest will abort.
		//   More formally, Hermes always maintains safety and
		// guarantees progress in the absence of faults by ensuring two
		// properties: (1) writes always commit, and (2) at most one of
		// possible concurrent RMWs to a key commits.
		pqitems, ok := s.key2items[keym.Key]
		if ok {
			// any tkt still in key2items has pending ACKS, else it
			// would have been removed by when they were all received.

			// copy as we'll modify pqitems.slc and we might do > 1 here.
			slc := append([]*pqTimeItem{}, pqitems.slc...)
			for _, it := range slc {
				tkt := it.tkt
				if tkt.Op == RMW && inv.TS.Compare(&tkt.TS) > 0 {
					tkt.Err = ErrAbortRMW
					s.deleteTicket(tkt.TicketID, true)
					tkt.Done.Close()
				}
			}
			// continue or return here?
		}
	}
	switch compare {
	case 0:
		s.actionI(inv, keym)
		s.ack(inv)
	case -1:
		s.ack(inv)
	case 1: // incoming INV for write with higher TS than ours.
		switch keym.State {
		case sValid:
			s.actionI(inv, keym)
			keym.State = sInvalid
			s.ack(inv)
		case sInvalid, sInvalidWR:
			s.actionI(inv, keym)
			s.ack(inv)
		case sWrite, sReplay:
			pendingRMW := keym.IsRMW
			// sReplay is just smaller-scoped sWrite, where
			// the node acts like a coordinator and tries
			// to get unblocked acting like a writer, right?
			// But I think we go-into sReplay in response to...
			// a timeout from a write not getting all its ACKs,
			// and it starts by sending out new round of INV
			// without changing the keym.TS. So there will
			// be a stalled original writer on a different
			// coordinator (that might be crashed).

			// Since the old writer's value is going to be
			// discarded anyway, can we just respond to the
			// to-be-discarded writer/caller now, and not make them wait any longer?
			// I think they are in the keym.LastWriterID ? yes,
			// they are, so we must do this before the actionI
			// obliterates it. This could be a mini replay or a full writer.
			s.releaseDiscardedWriter(keym)

			// buffered readers can still wait until
			// the new write completes and get that value.
			// Since we do that, the reader(s) still need
			// need resuming from InvalidWR, and of course
			// the originating writer but they will always
			// be on a different node (and be in sWrite)
			// rather than on a follower (only followers
			// can get into sInvalidWR, b/c coordinators
			// never send INV to themselves).
			s.actionI(inv, keym)

			// "The Transient state indicates a coordinator with a
			// pending write that got invalidated. While not required,
			// the Transient state is useful for tracking when
			// the coordinator’s original write completes,
			// hence allowing the coordinator
			// to notify the client of the write's completion.
			// Blind writes keep the transient state so the overwritten
			// writer can still be released. Pending RMWs are aborted by
			// higher timestamps, matching receive_write_inv/receive_rmw_inv
			// in the checked Ivy spec.
			if pendingRMW {
				keym.State = sInvalid
			} else {
				keym.State = sInvalidWR // == "Transient" state
			}
			s.ack(inv)
		}
	}
	return
}

// send the response to the write requestor.
func (s *HermesNode) completeWrite(keym *KeyMeta, ticketID string) {

	if ticketID != "" {
		// find the pending writes for this ticket
		item, ok := s.tkt2item[ticketID]
		if !ok {
			panic(fmt.Sprintf("no pending write for ticketID='%v', key='%v'", ticketID, string(keym.Key)))
			return
		}
		tkt := item.tkt

		// completing the write
		keym.Val = tkt.Val
		keym.TS = tkt.TS
		keym.LastWriterID = tkt.FromID

		s.deleteTicket(tkt.TicketID, true)
		//if the write was started locally, respond to any waiting writers.
		//vv("%v completeWrite is about to tkt.Done.Close() on tkt='%v'", s.me, tkt.String())
		tkt.Done.Close()

		if s.nextWakeTicket == tkt {
			s.nextWakeTicket = nil
			s.nextWakeCh = nil
			s.nextWake = time.Time{}
			s.setWakeup()
		}
	} // end if ticketID != ""

	// all readers waiting on this key also need to get unblocked
	s.drainValidKeyWaiters(keym)
	//for _, it := range readers {
	//	tkt2 := it.value
	//	s.completeRead(keym, tkt2)
	//}
}

/* replace by unblockReadsFor()
func (s *HermesNode) completeRead2(keym *KeyMeta, tkt *HermesTicket) {
	if tkt != nil {
		vv("top of completeRead() for key '%v', tkt.TicketID='%v'", string(keym.Key), tkt.TicketID)
		tkt.Val = keym.Val
		tkt.TS = keym.TS
		s.deleteTicket(tkt.TicketID, false)

		vv("%v completeRead is about to tkt.Done.Close() on tkt='%v'", s.me, tkt.String())
		tkt.Done.Close()
		// continue below to check for other reads needing unblocking...
	} else {
		vv("top of completeRead() for key '%v', tkt=nil", string(keym.Key))
	}
	s.unblockReadsFor(keym)
}
*/

func (s *HermesNode) unblockReadsFor(keym *KeyMeta) {
	//vv("%v unblockReadsFor('%v') top", s.me, string(keym.Key))

	pqitems, ok := s.key2items[keym.Key]
	if !ok {
		return
	}
	//vv("In unblockReadsFor('%v'): %v other items to maybe complete if they are reads", string(keym.Key), len(pqitems.slc))
	// filter out the writes
	// copy first since it will change as we delete Tickets.
	slc := append([]*pqTimeItem{}, pqitems.slc...)
	for _, it := range slc {
		tkt := it.tkt
		if tkt.Op != WRITE && tkt.Op != RMW {
			tkt.Val = keym.Val
			tkt.TS = keym.TS
			s.deleteTicket(tkt.TicketID, false)

			if s.nextWakeTicket == tkt {
				s.nextWakeTicket = nil
			}

			//vv("%v unblockReadsFor('%v') about to tkt.Done.Close() on tkt='%v'", s.me, string(keym.Key), tkt.String())
			tkt.Done.Close()
		}
	}
	if s.nextWakeTicket == nil {
		s.nextWakeCh = nil
		s.nextWake = time.Time{}
		s.setWakeup()
	}
}

func (s *HermesNode) drainValidKeyWaiters(keym *KeyMeta) {
	for keym != nil && keym.State == sValid {
		pqitems, ok := s.key2items[keym.Key]
		if !ok {
			return
		}
		slc := append([]*pqTimeItem{}, pqitems.slc...)
		progressed := false
		for _, it := range slc {
			if it == nil || it.tkt == nil {
				continue
			}
			tkt := it.tkt
			if _, ok := s.tkt2item[tkt.TicketID]; !ok {
				continue
			}
			if tkt.PseudoTicketForAckAccum {
				continue
			}
			switch tkt.Op {
			case READ:
				tkt.Val = keym.Val
				tkt.TS = keym.TS
				s.deleteTicket(tkt.TicketID, false)
				tkt.Done.Close()
				progressed = true
				break
			case WRITE, RMW:
				if tkt.TS.Compare(&keym.TS) != 0 {
					continue
				}
				tkt.keym = keym
				s.writeReq(tkt)
				return
			}
			if progressed {
				break
			}
		}
		if !progressed {
			return
		}
	}
}

func (s *HermesNode) deleteTicket(ticketID string, wasWrite bool) *HermesTicket {
	//vv("top of deleteTicket for ticketID='%v'", ticketID)
	item, ok := s.tkt2item[ticketID]
	if !ok {

		if wasWrite {
			panic(fmt.Sprintf("what here? we are in deleteTicket(): why is not ticketID='%v' found in our tkt2item index, at node '%v'; tkt2item='%#v'; wasWrite=%v", ticketID, s.me, s.tkt2item, wasWrite))
		}
		//vv("no ticketID '%v' ticket found. reads may just be already valid and not have needed a ticket (maybe?). len(s.buffered) = %v", ticketID, len(s.buffered))
		// debug...
		//for i, b := range s.buffered {
		//	tkt := b.value
		//	vv("buffered ticket[%v] has key '%v' (Val '%v'): '%#v' (deadline: '%v' in '%v')", i, string(tkt.Key), string(tkt.Val), tkt, b.priority, b.priority.Sub(time.Now()))
		//}
		return nil
	}
	tkt := item.tkt
	// only delete from tkt2item. also deletes from key2items and timeoutPQ.
	delete(s.tkt2item, ticketID)
	pqitems, ok := s.key2items[tkt.Key]
	if ok {
		for i, it := range pqitems.slc {
			if it == item {
				pqitems.slc = append(pqitems.slc[:i], pqitems.slc[i+1:]...)
				if len(pqitems.slc) == 0 {
					delete(s.key2items, tkt.Key)
				} else {
					//vv("key '%v' still has %v queued tickets: '%#v'", string(tkt.Key), len(pqitems.slc), pqitems.slc)
				}
				break
			}
		}
	}
	pqSize := s.timeoutPQ.size()
	if pqSize > 0 {
		s.timeoutPQ.delOneItem(item)
	}
	// adjust the wakeup if we are deleting the top of the PQ.
	if s.nextWakeTicket == tkt {
		s.nextWakeCh = nil
		s.nextWakeTicket = nil
		s.nextWake = time.Time{}
		s.setWakeup()
	}

	//for i, it := range s.buffered {
	//	if it == item {
	//		s.buffered = append(s.buffered[:i], s.buffered[i+1:]...)
	//		break
	//	}
	//}
	return tkt
}

func (s *HermesNode) recvAck(ack *ACK) (err error) {

	if ack.EpochV != s.EpochV {
		panicf("should never happen that ack.EpochV(%v) != s.EpochV(%v) here", ack.EpochV, s.EpochV)
	}

	var tkt *HermesTicket
	//vv("%v recvAck(ack='%v')", s.me, ack)
	key := ack.Key
	keym, ok := s.store[key]
	//vv("%v recvAck ok = '%v', for key='%v': ack='%v'", s.me, ok, string(key), ack)
	if !ok {
		// no keym, yet. should we be making one?
		if !s.o3Enabled() {
			return ErrKeyNotFound
		}
		// due to network timing issues, the
		// bcast ACK could arrive before the bcast INV.
		// Go ahead and save the ACK on a ticket...

		// with O3 optimization broadcasting ACKS, we will often get an ack for a
		// ticket that is not our own. Don't freak, just make a new Ticket to
		// accumulate acks on, so we can O3: go faster (one net hop instead of two
		// to a valid read).

		tkt, ok = s.getTicket(ack.TicketID)
		if !ok {
			tkt = s.NewHermesTicket(WRITE, key, nil, ack.FromID, 0)
			tkt.TicketID = ack.TicketID // match the sender
			tkt.PseudoTicketForAckAccum = true
			//tkt.Val = inv.Val // not avail yet. save when the INV comes in.
			tkt.TS = ack.TS
			//tkt.keym = keym // not available yet.
			s.actionAbRecordPending(tkt)
		}
		tkt.ackVector[ack.FromID] = true
		return nil // no keym yet, nothing below to do.
	}
	// "[O1] Eliminating unnecessary validations When the
	// coordinator of a write gathers all of its ACKs but discovers a
	// concurrent write to the same key with a higher timestamp
	// (i.e., was in the transient sInvalidWR state), it does not need to broadcast VAL
	// messages (Coordinator_VAL), thus saving valuable network bandwidth.

	if tkt, ok = s.getTicket(ack.TicketID); ok && !tkt.PseudoTicketForAckAccum {
		if ack.TS.Compare(&tkt.TS) != 0 {
			return nil
		}
		if tkt.Ready {
			tkt.Ready = false
		}
		if !tkt.ackVector[ack.FromID] {
			tkt.ackVector[ack.FromID] = true
		}
		if s.markReady(tkt) {
			s.completeReady(tkt)
		}
		return nil
	}

	cmp := ack.TS.Compare(&keym.TS)
	if s.o3Enabled() {
		// INVAR: have keym

		// due to network timing issues, the
		// bcast ACK could arrive before the bcast INV.
		// Go ahead and save the ACK on a ticket...
		tkt, ok := s.getTicket(ack.TicketID)

		if ok {
			//vv("%v recvAck cmp='%v'; tkt[ack.TicketID]='%v'", s.me, cmp, tkt)
			if cmp < 0 {
				// ack too old
				//vv("%v recvAck ack too old! delete it. cmp='%v'; tkt[ack.TicketID]='%v'", s.me, cmp, tkt)
				s.deleteTicket(tkt.TicketID, false)
				return
			}
		} else {
			//vv("%v recvAck has no tkt for ack", s.me)
		}

		if !ok {
			// with O3 optimization broadcasting ACKS, we will often get an ack for a
			// ticket that is not our own. Don't freak, just make a new Ticket to
			// accumulate acks on, so we can go faster (one net hop instead of two
			// to a valid read).
			tkt = s.NewHermesTicket(WRITE, keym.Key, nil, ack.FromID, 0)
			tkt.TicketID = ack.TicketID // match the sender
			tkt.PseudoTicketForAckAccum = true

			tkt.TS = ack.TS
			tkt.keym = keym
			s.actionAbRecordPending(tkt)
		}
		tkt.ackVector[ack.FromID] = true
		if tkt.PseudoTicketForAckAccum {
			s.tryO3Complete(tkt, keym)
			return nil
		}
	}
	//vv("%v recvAck cmp = '%v', keym='%v'; ack='%v'", s.me, cmp, keym, ack)
	// won't find ticket... if that write already completed.

	// in recvAck
	if cmp != 0 {
		// is this correct? yes. We only want
		// to count ACKs for the most recent write;
		// ACKs for discarded writes should just be dropped.
		return
	}
	// we are in recvAck
	//vv("%v recvAck state='%v', ack='%v'; keym='%v'", s.me, stateString(keym.State), ack, keym)
	switch keym.State {
	case sValid, sInvalid:
		// ignored, unless...
		if keym.State == sInvalid && s.o3Enabled() {
			// same as sInvaliWR
			lastAck, isWrite, tkt2 := s.actionLA(ack, keym)
			if lastAck {
				//vv("%v last ack seen for useBcastAckOptimization in sInvalid", s.me) // not seen

				// keym has the value, but pseudo tkt does not... and
				// completeWrite will over-write keym.Val with txt.val, so:
				var ticketID string
				if tkt2 != nil {
					ticketID = tkt2.TicketID
					tkt2.TS = keym.TS
					tkt2.Val = keym.Val
				}
				keym.State = sValid // TODO: want this here? its not in the transition table.
				if isWrite {
					s.completeWrite(keym, ticketID)
				} else {
					s.drainValidKeyWaiters(keym)
				}
			}
		}
	case sInvalidWR:
		// does actionLA lookup by ack.TicketID? yes. That
		// is the ticket referenced.
		lastAck, isWrite, _ := s.actionLA(ack, keym)
		if lastAck {
			keym.State = sValid // TODO: want this here? its not in the transition table.
			if isWrite {
				// since the ack.TS matches the keym.TS, this is
				// the last ack over the over-writing most recent write.
				s.completeWrite(keym, ack.TicketID)
			} else {
				// TODO: keym.State = sInvalid // why this? it is in the transition
				// table but makes no sense:
				// after we finish re-playing (a recovery action)
				// and then have another later write come in on top of
				// of us and then that write completes...
				// we should resume the read, but mark as valid (now above).
				//s.actionRR(keym, ack.TicketID)
				s.drainValidKeyWaiters(keym)
			}
			// Q: why don't we send out VALIDATES here, like sWrite below does?
			// A: because only a follower can get into sInvalidWR, so
			// the coordinator for the most recent INV will do that; it's
			// not our responsibility. But we have a most recent ack.TS, so...
			// we must have sent the INV in the first place... which means
			// I'm not sure how we can ever arrive here. Maybe in RMW?
		}
		// we are in recvAck
	case sWrite:
		lastAck, isWrite, _ := s.actionLA(ack, keym)
		//vv("%v recvAck state sWrite, ack='%v'; lastAck='%v'; keym='%v'", s.me, ack, lastAck, keym) // node 0 only seen for 1st val 123, not for 2nd val 45; on test 006. and not for node2.
		if !isWrite {
			panic("really should be isWrite true")
		}
		if lastAck {
			keym.State = sValid
			s.completeWrite(keym, ack.TicketID)
			if !s.o3Enabled() {
				valid := &VALIDATE{
					TicketID: ack.TicketID,

					// FromID could be s.PeerID? but methinks should correspond to TicketID
					FromID: ack.FromID,
					Key:    key,
					EpochV: s.EpochV,
					TS:     ack.TS, // ack.TS is equal to keym.TS, so either is fine.
				}
				// "Send validations once acknowledments are received from all alive nodes"
				s.bcastValid(valid)
			}
		}
		// we are in recvAck
	case sReplay:
		// if a node went down, causing a replay in
		// order to satisfy a read we will never
		// get the "last" ack... unless we have
		// an RM group membership size change.
		lastAck, isWrite, _ := s.actionLA(ack, keym)
		_ = isWrite
		// We can replay writes or reads...
		// "In contrast, the loss of a VAL message is handled by the
		// follower using a write replay."
		//
		// Also, from Hermes.tla: "[there is a possible] optimization to
		// not replay when we have gathered acks from all alive".

		// Safely replayable writes: Node and network faults during
		// a write to a key may leave the key in a permanently Invalid
		// state in some or all of the nodes. To prevent this, Hermes
		// allows any invalidated operational replica to replay the write
		// to completion without violating linearizability. This is
		// accomplished using two mechanisms. First, the new value for
		// a key is propagated to the replicas in INV messages
		// (Figure 2a). Such early value propagation guarantees that every
		// invalidated node is aware of the new value. Secondly,
		// logical timestamps enable a precise global ordering of writes in
		// each of the replicas. By combining these ideas, a node that
		// finds a key in an Invalid state for an extended period can
		// safely replay a write by taking on a coordinator role and
		// retransmitting INV messages to the replica ensemble with
		// the original timestamp (i.e., original version number and coordID),
		// hence preserving the global write order.

		if lastAck {
			keym.State = sValid
			// actionRR will apply the keym.Val to tkt.Val
			//s.actionRR(keym, ack.TicketID)
			s.drainValidKeyWaiters(keym)
			if !s.o3Enabled() {
				valid := &VALIDATE{
					TicketID: ack.TicketID,
					FromID:   s.PeerID,
					Key:      key,
					EpochV:   s.EpochV,
					TS:       ack.TS, // correct?
				}
				s.bcastValid(valid)
			}
		}
	}
	return // end of recvAck
}

func (s *HermesNode) recvValidate(v *VALIDATE) (err error) {

	if v.EpochV != s.EpochV {
		panicf("should never happen that VALIDATE.EpochV(%v) != s.EpochV(%v) here", v.EpochV, s.EpochV)
	}

	key := v.Key
	keym, ok := s.store[key]
	//vv("%v recvValidate(valid='%v'); keym='%v', ok='%v'", s.me, v, keym, ok)
	if !ok {
		panic("what here?")
		return ErrKeyNotFound
	}

	cmp := v.TS.Compare(&keym.TS)
	//vv("%v recvValidate(valid='%v'); keym='%v', ok='%v'; cmp='%v'", s.me, v, keym, ok, cmp)
	if cmp != 0 {
		// "F_VAL: When a follower receives a VAL message,
		// it transitions the key to the Valid state if
		// and only if the received
		// timestamp is equal to the key’s local timestamp. Otherwise,
		// the VAL message is simply ignored."
		return
	}
	switch keym.State {
	case sValid:
		// nothing to do
	case sInvalid:
		keym.State = sValid
		// We known keym.TS == v.TS, but

		// now we have to resume any blocked reads, right?
		// this is not in the transition table...
		//vv("seems like we should be unblocking reads here... len %v buffered='%#v'", len(s.buffered), s.buffered)
		//s.actionRR(keym, v.TicketID)
		s.drainValidKeyWaiters(keym)

	case sInvalidWR:
		keym.State = sValid
		s.drainValidKeyWaiters(keym)
		// we are in recvValidate
	case sWrite:
		keym.State = sValid
		s.drainValidKeyWaiters(keym)
	case sReplay:
		//s.actionRR(keym, v.TicketID) // is RR == Retry Read?
		keym.State = sValid
		s.drainValidKeyWaiters(keym)
	}
	return
}

// we should only be called when s.nextWakeCh fires,
// since we reset it. This has combined failed-coordinator
// and failed-follower logic, so it follows up on
// both reads and writes in progress.
//
// "[A] node that finds a key in an Invalid
// state for an extended period can
// safely replay a write by taking on a coordinator role and
// retransmitting INV messages to the replica ensemble with
// the original timestamp (i.e., original version number and coordID),
// hence preserving the global write order."
// (page 205 of the hermes paper).
func (s *HermesNode) checkCoordOrFollowerFailed() {
	//vv("%v top of checkCoordFailed()", s.me)

	s.nextWakeCh = nil // allow GC of timer.
	s.nextWakeTicket = nil
	defer s.setWakeup()

	for {
		// process all until no more past their deadline
		if s.timeoutPQ.size() <= 0 {
			return
		}
		tkt, deadline := s.timeoutPQ.peek() // s.timeoutPQ is type pqTime
		now := time.Now()
		if now.Before(deadline) {
			return
		}
		s.timeoutPQ.pop()
		//makes 009 red if we add this here; just leave it in the actionBR when coordFailed.
		//s.deleteTicket(tkt.TicketID, tkt.Op == WRITE || tkt.Op == RMW)

		//vv("%v checkCoordFailed detects failure over deadline: tkt='%v'", s.me, tkt)
		if tkt.PseudoTicketForAckAccum {
			// TODO: are these fair game too? Should we ignore/delete them?
		}
		keym := tkt.keym
		key := keym.Key

		switch keym.State {
		case sInvalid: // failed coordinator case
			//vv("%v checkCoordFailed sees sInvalid: (key='%v', tkt.FromID='%v')", s.me, string(key), rpc.AliasDecode(tkt.FromID))

			coordFailed := !tkt.messageLossTimeout.IsZero() && now.After(tkt.messageLossTimeout)

			//vv("%v checkCoordFailed sees coordFailed = '%v'", s.me, coordFailed)
			if coordFailed {
				// Replay even if the writer is still live: a lost
				// VALIDATE is never resent, so waiting on the writer
				// blocked reads of this key forever. The replay still
				// needs ACKs from every live member, and the live
				// writer ACKs an equal-timestamp INV, so safety is
				// unchanged (Hermes §3.4; CR-D-74).
				// buffer the read, "same as actionW, but without incrementing TS"
				s.actionBR(tkt)
				keym.State = sReplay
				invalidation := &INV{
					TicketID: tkt.TicketID,
					Key:      key,
					Val:      keym.Val,
					TS:       keym.TS,
					EpochV:   s.EpochV,
					FromID:   s.PeerID, // must be us, so they reply to us.
					IsRMW:    keym.IsRMW,
				}
				s.bcastInval(key, invalidation)
			}
		case sInvalidWR: // failed follower case
			// TODO: I think we must wait (for consistency) for a majority of ACK first.
			if len(s.liveNodes) > 0 && !s.ackSetCoversLiveMembers(tkt) {
				s.retransmitPending(tkt, keym)
				continue
			}

			if tkt.Op == WRITE || tkt.Op == RMW {
				s.completeWrite(keym, tkt.TicketID) // really?
			} else {
				keym.State = sInvalid
				//s.actionRR(keym, tkt.TicketID)
				s.unblockReadsFor(keym)
			}

		case sWrite: // failed follower case
			// TODO: It seems to me that we should be requiring a majority of ACK at
			// least before we do this...
			// TODO: I think we must wait (for consistency) for a majority of ACK first.

			//vv("%v failed follower: complete write, move to Valid, bcast Valid.", s.me)
			if tkt.Op == RMW && len(s.liveNodes) > 0 && !s.ackSetCoversLiveMembers(tkt) {
				// a lost ACK round of an RMW is retried like a
				// blind write's, never dropped (CR-D-74).
				s.retransmitPending(tkt, keym)
				continue
			}
			if tkt.Op == WRITE {
				if len(s.liveNodes) > 0 && !s.ackSetCoversLiveMembers(tkt) {
					s.retransmitPending(tkt, keym)
					continue
				}
				keym.State = sValid
				s.completeWrite(keym, tkt.TicketID)
				if !s.o3Enabled() {
					valid := &VALIDATE{
						TicketID: tkt.TicketID,
						FromID:   s.PeerID,
						Key:      keym.Key,
						EpochV:   s.EpochV,
						TS:       keym.TS,
					}
					s.bcastValid(valid)
				} else {
					//s.actionRR(keym, tkt.TicketID)
					s.drainValidKeyWaiters(keym)
				}
			}
		case sReplay: // failed follower case
			// TODO: I think we must wait (for consistency) for a full round of all member ACK first?
			if len(s.liveNodes) > 0 && !s.ackSetCoversLiveMembers(tkt) {
				s.retransmitPending(tkt, keym)
				continue
			}
			keym.State = sValid
			//s.actionRR(keym, tkt.TicketID)
			s.drainValidKeyWaiters(keym)
			if !s.o3Enabled() {
				valid := &VALIDATE{
					TicketID: tkt.TicketID,
					FromID:   s.PeerID,
					Key:      keym.Key,
					EpochV:   s.EpochV,
					TS:       keym.TS,
				}
				s.bcastValid(valid)
			}
		}
	}
}

func (s *HermesNode) setWakeup() {
	//vv("setWakeup disabled for debugging.")
	//return
	sz := s.timeoutPQ.size()
	//vv("%v setWakeup() called. timeoutPQ sz = %v", s.me, sz)
	if sz > 0 {
		tkt, nextWake := s.timeoutPQ.peek()
		if !nextWake.IsZero() && nextWake.After(s.nextWake) {
			// lets not wakeup only to have a few microseconds left to wait.
			s.nextWake = nextWake.Add(10 * time.Microsecond)
			dur := s.nextWake.Sub(time.Now())
			s.nextWakeCh = time.After(dur)
			s.nextWakeTicket = tkt
			//vv("setWakeup set nextWakeCh to wake at %v in %v", s.nextWake, dur)
			return
		}
	}
	// no point in polling in select if nothing needed.
	s.nextWakeCh = nil
	s.nextWakeTicket = nil
	s.nextWake = time.Time{}
}

func (s *HermesNode) reconfigRM() {
	// "• CRMW-replay: After an RM reconfiguration, the coordinator
	// resets any gathered ACKs of a pending RMW and replays
	// the RMW to ensure it is not conflicting."

	//for _, item := range s.timeoutPQ {
	for it := s.timeoutPQ.tree.Min(); !it.Limit(); it = it.Next() {
		item := *it.Item().(*pqTimeItem)

		tkt := item.tkt
		if tkt.Op == RMW {
			tkt.ackVector = make(map[string]bool)
			s.replayRMW(tkt)
		}
	}
}

func (s *HermesNode) replayRMW(tkt *HermesTicket) {
	if tkt == nil || tkt.Op != RMW {
		return
	}
	keym := tkt.keym
	if keym == nil {
		keym = s.store[tkt.Key]
		tkt.keym = keym
	}
	if keym == nil {
		return
	}
	if len(tkt.Val) == 0 {
		tkt.Val = keym.Val
	}
	tkt.Ready = false
	tkt.ackVector = map[string]bool{s.PeerID: true}
	keym.State = sReplay
	keym.IsRMW = true
	s.actionAbRecordPending(tkt)
	s.bcastInval(keym.Key, &INV{
		TicketID: tkt.TicketID,
		FromID:   s.PeerID,
		Key:      keym.Key,
		Val:      tkt.Val,
		TS:       tkt.TS,
		EpochV:   s.EpochV,
		IsRMW:    true,
	})
}

func (s *HermesNode) applyMembershipChange(reply *tube.PingReply) {
	if reply == nil {
		return
	}
	if reply.Vers != nil {
		s.EpochV.Epoch = reply.Vers.CzarLeaseEpoch
		s.EpochV.Version = reply.Vers.WithinCzarVersion
	}
	s.liveNodes = s.liveNodesFromReply(reply)
	s.lastMembership = reply
	s.connectMembershipPeers(reply)

	tickets := make([]*HermesTicket, 0, len(s.tkt2item))
	for _, item := range s.tkt2item {
		tickets = append(tickets, item.tkt)
	}
	for _, tkt := range tickets {
		keym := tkt.keym
		if keym == nil {
			keym = s.store[tkt.Key]
			tkt.keym = keym
		}
		if keym == nil {
			continue
		}
		currentPending := tkt.TS.Compare(&keym.TS) == 0 &&
			(tkt.Op == WRITE || tkt.Op == RMW || keym.State == sReplay)
		if currentPending {
			tkt.ackVector = map[string]bool{s.PeerID: true}
			tkt.Ready = false
			if keym.State == sWrite {
				keym.State = sReplay
			}
			s.bcastInval(keym.Key, &INV{
				TicketID: tkt.TicketID,
				FromID:   s.PeerID,
				Key:      keym.Key,
				Val:      keym.Val,
				TS:       keym.TS,
				EpochV:   s.EpochV,
				IsRMW:    keym.IsRMW,
			})
		}
		if s.markReady(tkt) {
			s.completeReady(tkt)
		}
	}
}

// appIdentity is how hermes addresses a member: by its advertised
// application (hermes) peer when it has one, else by its Tube
// details (CR-D-71).
func appIdentity(plus *tube.PeerDetailPlus) (name, peerID, url string) {
	if plus == nil || plus.Det == nil {
		return
	}
	name, peerID, url = plus.Det.Name, plus.Det.PeerID, plus.Det.URL
	if plus.AppPeerID != "" {
		peerID, url = plus.AppPeerID, plus.AppURL
	}
	return
}

// forgetCircuit drops a dead peer circuit from s.ckt, if it is
// still the current one for that peer, and redials current members
// so a transient link drop does not lose that peer for good (CR-D-72).
func (s *HermesNode) forgetCircuit(ckt *rpc.Circuit) {
	if ckt == nil {
		return
	}
	if cur, ok := s.ckt[ckt.RemotePeerID]; ok && cur == ckt {
		delete(s.ckt, ckt.RemotePeerID)
		if s.lastMembership != nil {
			s.connectMembershipPeers(s.lastMembership)
		}
	}
}

func (s *HermesNode) liveNodesFromReply(reply *tube.PingReply) []string {
	if reply == nil || reply.Members == nil {
		return nil
	}
	seen := make(map[string]bool)
	var live []string
	add := func(id string) {
		if id == "" || seen[id] {
			return
		}
		seen[id] = true
		live = append(live, id)
	}
	if reply.Members.CzarDet != nil {
		_, id, _ := appIdentity(reply.Members.CzarDet)
		add(id)
	}
	if reply.Members.PeerNames != nil {
		for _, plus := range reply.Members.PeerNames.All() {
			_, id, _ := appIdentity(plus)
			add(id)
		}
	}
	return live
}

func (s *HermesNode) connectMembershipPeers(reply *tube.PingReply) {
	if s.MyPeer == nil || reply == nil || reply.Members == nil {
		return
	}
	connect := func(plus *tube.PeerDetailPlus) {
		name, peerID, url := appIdentity(plus)
		// skip self by name too: our Tube client has another PeerID.
		if peerID == "" || peerID == s.PeerID || name == s.name || url == "" {
			return
		}
		if _, ok := s.ckt[peerID]; ok {
			return
		}
		firstFrag := s.newFrag()
		firstFrag.ToPeerName = name
		firstFrag.SetUserArg("fromPeerName", s.name)
		firstFrag.SetUserArg("toPeerName", name)
		ckt, _, _, err := s.MyPeer.NewCircuitToPeerURL("hermes-ckt", url, firstFrag, 0, "", name)
		if err != nil {
			return
		}
		go func() {
			select {
			case s.MyPeer.NewCircuitCh <- ckt:
			case <-s.halt.ReqStop.Chan:
				ckt.Close(ErrShutDown)
			}
		}()
	}
	if reply.Members.CzarDet != nil {
		connect(reply.Members.CzarDet)
	}
	if reply.Members.PeerNames != nil {
		for _, plus := range reply.Members.PeerNames.All() {
			connect(plus)
		}
	}
}

func (s *HermesNode) mustGetTicket(ticketID string) *HermesTicket {
	item, ok := s.tkt2item[ticketID]
	if !ok {
		panic(fmt.Sprintf("mustGetTicket(ticketID='%v') could not find Ticket", ticketID))
	}
	return item.tkt
}

func (s *HermesNode) getTicket(ticketID string) (tkt *HermesTicket, ok bool) {
	var item *pqTimeItem
	item, ok = s.tkt2item[ticketID]
	if !ok {
		return
	}
	tkt = item.tkt
	return
}

func (s *HermesNode) markReady(tkt *HermesTicket) bool {
	if tkt == nil {
		return false
	}
	if tkt.Ready {
		return true
	}
	if !s.ackSetCoversLiveMembers(tkt) {
		return false
	}
	tkt.Ready = true
	return true
}

func (s *HermesNode) ackSetCoversLiveMembers(tkt *HermesTicket) bool {
	if tkt == nil {
		return false
	}
	live := s.liveMemberIDs()
	if len(live) == 0 {
		return len(tkt.ackVector) >= s.cfg.ReplicationDegree
	}
	for _, id := range live {
		if !tkt.ackVector[id] {
			return false
		}
	}
	return true
}

func (s *HermesNode) liveMemberIDs() []string {
	if len(s.liveNodes) > 0 {
		return append([]string(nil), s.liveNodes...)
	}
	ids := make([]string, 0, len(s.ckt)+1)
	if s.PeerID != "" {
		ids = append(ids, s.PeerID)
	}
	for id := range s.ckt {
		ids = append(ids, id)
	}
	return ids
}

func (s *HermesNode) isLive(peerID string) bool {
	if peerID == "" {
		return false
	}
	for _, id := range s.liveMemberIDs() {
		if id == peerID {
			return true
		}
	}
	return false
}

func (s *HermesNode) retransmitPending(tkt *HermesTicket, keym *KeyMeta) {
	if tkt == nil || keym == nil {
		return
	}
	s.actionAbRecordPending(tkt)
	s.bcastInval(keym.Key, &INV{
		TicketID: tkt.TicketID,
		FromID:   s.PeerID,
		Key:      keym.Key,
		Val:      keym.Val,
		TS:       tkt.TS,
		EpochV:   s.EpochV,
		IsRMW:    tkt.Op == RMW || keym.IsRMW,
	})
}

func (s *HermesNode) completeReady(tkt *HermesTicket) bool {
	if tkt == nil || !tkt.Ready {
		return false
	}
	keym := tkt.keym
	if keym == nil {
		keym = s.store[tkt.Key]
	}
	if keym == nil {
		return false
	}
	if s.pendingTicketConflicts(tkt) {
		return s.completeConflictedReady(keym, tkt)
	}
	cmp := tkt.TS.Compare(&keym.TS)
	switch {
	case cmp == 0:
		return s.completeReadyCurrent(keym, tkt)
	case cmp < 0:
		return s.completeReadyOverwritten(keym, tkt)
	default:
		return false
	}
}

func (s *HermesNode) pendingTicketConflicts(tkt *HermesTicket) bool {
	if tkt == nil {
		return false
	}
	rmwCompleted := s.completedRMWVersion[tkt.Key]
	writeCompleted := s.completedWriteVersion[tkt.Key]
	if tkt.Op == RMW {
		if other, ok := rmwCompleted[tkt.TS.Version]; ok && other.Compare(&tkt.TS) != 0 {
			return true
		}
		if writeCompleted[tkt.TS.Version] || writeCompleted[tkt.TS.Version+1] {
			return true
		}
		return false
	}
	if tkt.Op == WRITE {
		if _, ok := rmwCompleted[tkt.TS.Version]; ok {
			return true
		}
		if _, ok := rmwCompleted[tkt.TS.Version-1]; ok {
			return true
		}
	}
	return false
}

func (s *HermesNode) completeConflictedReady(keym *KeyMeta, tkt *HermesTicket) bool {
	if tkt.Op == RMW {
		tkt.Err = ErrAbortRMW
	} else {
		tkt.Err = ErrOverWrit
	}
	s.deleteTicket(tkt.TicketID, tkt.Op == WRITE || tkt.Op == RMW)
	tkt.Done.Close()
	if keym.State == sWrite && tkt.TS.Compare(&keym.TS) == 0 {
		keym.State = sInvalid
	}
	return true
}

func (s *HermesNode) completeReadyCurrent(keym *KeyMeta, tkt *HermesTicket) bool {
	if tkt.Op == WRITE || tkt.Op == RMW {
		keym.Val = tkt.Val
		keym.TS = tkt.TS
		keym.IsRMW = tkt.Op == RMW
		keym.LastWriterID = tkt.FromID
	}
	s.recordCompletedTicket(tkt)
	keym.State = sValid
	if tkt.Op == READ {
		tkt.Val = keym.Val
		tkt.TS = keym.TS
	}
	s.deleteTicket(tkt.TicketID, tkt.Op == WRITE || tkt.Op == RMW)
	tkt.Done.Close()
	if !s.o3Enabled() {
		s.bcastValid(&VALIDATE{
			TicketID: tkt.TicketID,
			FromID:   s.PeerID,
			Key:      keym.Key,
			EpochV:   s.EpochV,
			TS:       keym.TS,
		})
	}
	s.drainValidKeyWaiters(keym)
	return true
}

func (s *HermesNode) completeReadyOverwritten(keym *KeyMeta, tkt *HermesTicket) bool {
	if tkt.Op == RMW {
		tkt.Err = ErrAbortRMW
		s.deleteTicket(tkt.TicketID, true)
		tkt.Done.Close()
		if keym.State == sInvalidWR {
			keym.State = sInvalid
		}
		return true
	}
	s.recordCompletedTicket(tkt)
	if tkt.Op == READ {
		if keym.State == sValid {
			tkt.Val = keym.Val
			tkt.TS = keym.TS
		} else {
			tkt.Err = ErrOverWrit
		}
	}
	s.deleteTicket(tkt.TicketID, tkt.Op == WRITE || tkt.Op == RMW)
	tkt.Done.Close()
	if keym.State == sInvalidWR {
		keym.State = sInvalid
	}
	return true
}

func (s *HermesNode) recordCompletedTicket(tkt *HermesTicket) {
	if tkt == nil {
		return
	}
	switch tkt.Op {
	case RMW:
		if s.completedRMWVersion == nil {
			s.completedRMWVersion = make(map[Key]map[int64]TS)
		}
		if s.completedRMWVersion[tkt.Key] == nil {
			s.completedRMWVersion[tkt.Key] = make(map[int64]TS)
		}
		s.completedRMWVersion[tkt.Key][tkt.TS.Version] = tkt.TS
	case WRITE:
		if s.completedWriteVersion == nil {
			s.completedWriteVersion = make(map[Key]map[int64]bool)
		}
		if s.completedWriteVersion[tkt.Key] == nil {
			s.completedWriteVersion[tkt.Key] = make(map[int64]bool)
		}
		s.completedWriteVersion[tkt.Key][tkt.TS.Version] = true
	}
}

//msgp:ignore HermesNode

type HermesNode struct {
	cfg *HermesConfig

	// lastMembership: the latest membership, to redial a peer whose
	// circuit died (CR-D-72).
	lastMembership *tube.PingReply

	// hermes protocol
	EpochV    EpochVers
	liveNodes []string
	member    *tube.RMember
	ClusterID string

	// our operating lease--for linearizability we
	// must stop serving if this expires.
	operLeaseUntilNanos atomic.Int64

	// the main key/value store.
	store map[Key]*KeyMeta

	completedRMWVersion   map[Key]map[int64]TS
	completedWriteVersion map[Key]map[int64]bool

	// pending reads/writes are stored as HermesTickets in
	// the timeoutPQ priority queue. The pq is sorted by messageLossTimeout,
	// and indexed by tkt2items, key2items, and buffered.
	// Use deleteHermesTicket() to remove from all of these conveniently.
	timeoutPQ *pqTime

	// index to find stuff in timeoutPQ,
	// with HermesTicket.TicketID as the key
	tkt2item map[string]*pqTimeItem
	// lookup all the items in timeoutPQ for a given Key
	key2items map[Key]*pqitems

	// order of timeoutPQ item arrival
	//buffered []*pqTimeItem

	// comms
	URL           string
	PeerID        string
	pushToPeerURL chan string
	MyPeer        *rpc.LocalPeer
	halt          *idem.Halter

	// ckt tracks all our peer replicas (does not include ourselves)
	ckt        map[string]*rpc.Circuit
	rpccfg     *rpc.Config
	srv        *rpc.Server
	name       string // "hermes_node_2" vs. srvServiceName which is always "hermes"
	writeReqCh chan *HermesTicket
	readReqCh  chan *HermesTicket

	// let main set this during config/Init if they want to
	// send in membership changes; NewHermesNode does not allocate it
	// at present as we assume that the reliable membership service
	// already does.
	UpcallMembershipChangeCh chan *tube.PingReply

	// same allocation strategy as Upcall
	OperatingLeaseRenewCh chan tube.OperatingLeaseRenewal // from PeerDetailPlus.RMemberLeaseUntilTm

	nextWake       time.Time
	nextWakeCh     <-chan time.Time
	nextWakeTicket *HermesTicket

	// convenience in debug printing
	me string

	testName string

	sentACKs      []*ACK
	sentINVs      []*INV
	sentVALIDATEs []*VALIDATE
}

type HermesConfig struct {
	// how many total nodes
	ReplicationDegree int

	// when should we do recovery logic to
	// compensate for a failed node.
	MessageLossTimeout time.Duration

	// skip encryption? (used to simplify and speed up tests)
	TCPonly_no_TLS bool

	UseSimNet bool
	RpcCfg    *rpc.Config `msg:"-"`

	// ServerHost, if set, is the host the hermes peer listens on;
	// default 127.0.0.1 (CR-D-71).
	ServerHost string `msg:"-"`

	// EnableO3 turns on the broadcast-ACK fast path. It is intentionally
	// opt-in while the guarded O3 pseudo-ticket implementation is being
	// completed.
	EnableO3 bool

	// for internal failure recovery testing,
	// e.g. to drop or ignore messages.
	// The int key hould correspond to the test number,
	// and the string value describes the condition.
	testScenario map[string]bool

	testName string
}

func (s *HermesNode) o3Enabled() bool {
	return useBcastAckOptimization && s != nil && s.cfg != nil && s.cfg.EnableO3
}

type HermesKeyState int

const (
	// stable
	sValid   HermesKeyState = 1
	sInvalid HermesKeyState = 2
	sWrite   HermesKeyState = 3
	sReplay  HermesKeyState = 4

	// unstable/transient state:
	sInvalidWR HermesKeyState = 5
)

func stateString(state HermesKeyState) string {
	switch state {
	case sValid:
		return "sValid"
	case sInvalid:
		return "sInvalid"
	case sWrite:
		return "sWrite"
	case sReplay:
		return "sReplay"
	case sInvalidWR:
		return "sInvalidWR"
	}
	panic(fmt.Sprintf("unknown state %v", int(state)))
}

func NewHermesNode(name string, cfg *HermesConfig) (node *HermesNode) {
	node = &HermesNode{
		cfg:                   cfg,
		name:                  name,
		ckt:                   make(map[string]*rpc.Circuit),
		store:                 make(map[Key]*KeyMeta),
		completedRMWVersion:   make(map[Key]map[int64]TS),
		completedWriteVersion: make(map[Key]map[int64]bool),

		// comms
		pushToPeerURL: make(chan string),
		halt:          idem.NewHalter(),
		writeReqCh:    make(chan *HermesTicket),
		readReqCh:     make(chan *HermesTicket),

		// pending reads/writes are stored as HermesTickets in
		// a priority queue sorted by messageLossTimeout,
		// and indexed by tkt2items and key2items (and maybe buffered).
		tkt2item:  make(map[string]*pqTimeItem),
		key2items: make(map[Key]*pqitems),

		timeoutPQ: newPqTime(),
	}
	if cfg != nil {
		node.testName = cfg.testName
	}
	return
}

// HermesTicket is how Read/Write operations are submitted
// to hermes in a goroutine safe way such that the
// caller can simply wait until the Done channel is closed
// to resume. It is exported for serialization purposes.
type HermesTicket struct {
	Key Key `zid:"0"`
	Val Val `zid:"1"`
	TS  TS  `zid:"2"`

	FromID string    `zid:"3"`
	EpochV EpochVers `zid:"4"`
	Err    error     `msg:"-"`

	// version of Err for transport only
	// (since the error interface does not serialize well).
	Errs string `zid:"5"`

	// TicketID is a unique identifier for each HermesTicket.
	TicketID string `zid:"6"`

	Op                      TicketOp `zid:"7"`
	PseudoTicketForAckAccum bool     `zid:"8"`

	Done *idem.IdemCloseChan `msg:"-"`

	keym *KeyMeta

	RMWFunc func(Val) Val `msg:"-"`

	// much easier to dedup acks with a map
	ackVector map[string]bool
	Ready     bool `msg:"-"`

	// should we return early and stop waiting
	// after a preset duration? 0 means wait forever.
	waitForValid time.Duration

	messageLossTimeout time.Time // mlt int
	// about messageLossTimeout, also known as mlt:
	//
	// "Write Replays: A request that finds a key in the Invalid state
	// for an extended period of time (determined via the mlt timer,
	// described in §3.4) triggers a write replay.
	//
	// The node servicing the request takes on the
	// coordinator role, transitions the key to the Replay
	// state and begins a write replay by re-executing
	// steps Coord_INV through Coord_VAL using the TS and value received
	// with the INV message. Note that the original TS is used in the
	// replay (i.e., the coordID is that of original coordinator) to allow the
	// write to be correctly linearized. Once the replay is completed,
	// the key transitions to the Valid state after which the initial
	// request is serviced."
	//
	// From section 3.4:
	// "Hermes uses the same idea of replaying writes if any of its
	// INV, ACK, or VAL messages is suspected to be lost. A message
	// is suspected to be lost for a key if the request’s message-loss
	// timeout (mlt), within which every write request is expected
	// to be completed, is exceeded. To detect the loss of an INV or
	// ACK for a particular write, the coordinator of the write resets
	// the request's mlt once it broadcasts INV messages. If the mlt
	// of a key is exceeded before its write completion, then the
	// coordinator suspects a potential message loss and resets the
	// request's mlt before retransmitting the write's INV broadcast.

}

func (t *HermesTicket) PreSaveHook() {
	if t.Err != nil {
		t.Errs = t.Err.Error()
	}
}

func (t *HermesTicket) PostLoadHook() {
	if t.Errs != "" {
		t.Err = errors.New(t.Errs)
	}
}

type TicketOp int64

const (
	UNSET TicketOp = 0
	NOOP  TicketOp = 1
	READ  TicketOp = 2
	WRITE TicketOp = 3
	RMW   TicketOp = 4
	//PSEUDO_WRITE TicketOp = 5
)

func (t TicketOp) String() (r string) {
	switch t {
	case UNSET:
		return "UNSET"
	case NOOP:
		return "NOOP"
	case READ:
		return "READ"
	case WRITE:
		return "WRITE"
	case RMW:
		return "RMW"
		//case PSEUDO_WRITE:
		//	return "PSEUDO_WRITE"
	}
	r = fmt.Sprintf("(unknown TicketOp: %v", int64(t))
	panic(r)
	return
}

func (t *HermesTicket) String() string {
	var dur time.Duration
	if !t.messageLossTimeout.IsZero() {
		dur = t.messageLossTimeout.Sub(time.Now())
	}
	av := "map[string]bool{"
	extra := ""
	for a, v := range t.ackVector {
		av += fmt.Sprintf("%v '%v':%v", extra, rpc.AliasDecode(a), v)
		extra = ","
	}
	av += "}"
	var keymStr string
	if t.keym != nil {
		keymStr = t.keym.String()
	}
	return fmt.Sprintf(`HermesTicket{
                Op: %v
               Key: "%v"
               Val: "%v"
                TS: %v
            FromID: %v
            EpochV: %v
               Err: %v
          TicketID: %v
PseudoTicketForAckAccum: %v
         ackVector: %v
      waitForValid: %v
messageLossTimeout: %v (in %v)
              keym: %v
}`, t.Op, string(t.Key), string(t.Val), t.TS.String(), rpc.AliasDecode(t.FromID),
		t.EpochV.String(),
		t.Err,
		t.TicketID, t.PseudoTicketForAckAccum, av, t.waitForValid,
		t.messageLossTimeout, dur, keymStr)
}

func (s *HermesNode) NewHermesTicket(
	op TicketOp,
	key Key,
	val Val,
	fromID string,
	waitForDur time.Duration,
) (tkt *HermesTicket) {

	tkt = &HermesTicket{
		Op:     op,
		Key:    key,
		Val:    val,
		EpochV: s.EpochV,
		//TS:       must be filled in by readReq/writeReq from the current keym.
		Done:         idem.NewIdemCloseChan(),
		FromID:       fromID,
		TicketID:     rpc.NewCallID(""),
		ackVector:    make(map[string]bool),
		waitForValid: waitForDur,
	}
	return
}

// Write a new value under key, or update key's existing
// value to val if key already exists.
//
// Setting waitForDur = 0 means the Write will
// wait indefinitely for the write to complete, and
// is a reasonable default. This provides strong consistency
// (linearizability) from all live replicas.
//
// Key versioning is used to make Write's action
// linearizable over a global total
// order of writes and reads to all live replicas. Any node can
// issue a Write, and any node can issue a Read, and
// both are linearizable with respect to each other.
// This provides the strongest and most intuitive
// consistency. It also gives us composability --
// a synonym for ease of use.
func (s *HermesNode) Write(key Key, val Val, waitForDur time.Duration) error {
	if !s.hasOperatingLease() {
		return ErrNoOperatingLease
	}

	tkt := s.NewHermesTicket(WRITE, key, val, s.PeerID, waitForDur)
	select {
	case s.writeReqCh <- tkt:
		// proceed to wait below for txt.done
	case <-s.halt.ReqStop.Chan:
		return ErrTimeOut
	}

	select {
	case <-tkt.Done.Chan:
		return tkt.Err
	case <-s.halt.ReqStop.Chan:
		return ErrShutDown
	}
}

// Read a key's value. Setting waitForDur = 0
// means the Read will wait indefinitely for a valid key.
//
// For production use, you may want a non-zero waitForDur
// timeout, if you are able to (and/or don't want to) wait
// for some tail events like the replica recovery
// protocol to finish.
//
// A waitForDur of -1 means try locally, but return
// ErrNotFound quickly if there is nothing here.
//
// The default waitForDur of 0 avoids
// races with writers, and still provides the fastest
// possible local read if the key is valid (not
// being written at the moment).
//
// Read only ever returns a linearizable, replicated value
// when the returned error is nil. Non-nil errors can
// include ErrTimeOut, ErrShutDown, and ErrNotFound, in
// which case val will be undefined but typically nil.
func (s *HermesNode) Read(key Key, waitForDur time.Duration) (val Val, err error) {
	if !s.hasOperatingLease() {
		return nil, ErrNoOperatingLease
	}

	tkt := s.NewHermesTicket(READ, key, val, s.PeerID, waitForDur)
	select {
	case s.readReqCh <- tkt:
		// proceed to wait below for txt.Done
	case <-s.halt.ReqStop.Chan:
		return nil, ErrTimeOut
	}

	select {
	case <-tkt.Done.Chan:
		return tkt.Val, tkt.Err
	case <-s.halt.ReqStop.Chan:
		return nil, ErrShutDown
	}
}

// ReadModifyWrite atomically derives and installs a new value from the current
// valid value for key. The update function is evaluated on the Hermes event
// loop when the key is valid, so the candidate value is tied to the timestamp
// base that the RMW actually used.
func (s *HermesNode) ReadModifyWrite(key Key, update func(Val) Val, waitForDur time.Duration) (val Val, err error) {
	if update == nil {
		return nil, fmt.Errorf("nil ReadModifyWrite update function")
	}
	if !s.hasOperatingLease() {
		return nil, ErrNoOperatingLease
	}

	tkt := s.NewHermesTicket(RMW, key, nil, s.PeerID, waitForDur)
	tkt.RMWFunc = update
	select {
	case s.writeReqCh <- tkt:
	case <-s.halt.ReqStop.Chan:
		return nil, ErrTimeOut
	}

	select {
	case <-tkt.Done.Chan:
		return tkt.Val, tkt.Err
	case <-s.halt.ReqStop.Chan:
		return nil, ErrShutDown
	}
}

// setOperLease / operLeaseUntil: the operating lease is renewed on
// the event loop and checked by Write/Read/RMW callers, so it is
// kept atomically as unix nanoseconds (CR-D-73); 0 means none.
func (s *HermesNode) setOperLease(until time.Time) {
	if until.IsZero() {
		s.operLeaseUntilNanos.Store(0)
		return
	}
	s.operLeaseUntilNanos.Store(until.UnixNano())
}

func (s *HermesNode) operLeaseUntil() time.Time {
	ns := s.operLeaseUntilNanos.Load()
	if ns == 0 {
		return time.Time{}
	}
	return time.Unix(0, ns)
}

func (s *HermesNode) hasOperatingLease() bool {
	until := s.operLeaseUntil()
	return !until.IsZero() && time.Now().Before(until)
}

func RunFromDiskConfig(ctx context.Context, configName string) error {
	const quiet = false
	const isTest = false
	const useSimNet = false
	tubeCfg, err := tube.LoadFromDiskTubeConfig(configName, quiet, useSimNet, isTest)
	if err != nil {
		return err
	}
	tubeCfg.PeerServiceName = "hermes"
	tubeCfg.RpcCfg.QuietTestMode = false
	tubeCfg.ClockDriftBound = 500 * time.Millisecond

	mem := tube.NewRMember("hermes", tubeCfg)
	mem.Start()
	select {
	case <-mem.Ready.Chan:
	case <-ctx.Done():
		return ctx.Err()
	}

	hcfg := &HermesConfig{
		ReplicationDegree:  3,
		MessageLossTimeout: 3 * time.Second,
		TCPonly_no_TLS:     tubeCfg.RpcCfg.TCPonly_no_TLS,
	}
	// bind beside our Tube client, not to loopback, so other
	// machines can reach this hermes peer (CR-D-71).
	hcfg.ServerHost = mem.AdvertisedHost()
	hnode := NewHermesNode(tubeCfg.MyName, hcfg)
	hnode.UpcallMembershipChangeCh = mem.UpcallMembershipChangeCh
	hnode.OperatingLeaseRenewCh = mem.OperatingLeaseRenewCh
	if err := hnode.Init(); err != nil {
		return err
	}
	// and advertise the hermes peer, not just the Tube client.
	mem.SetAppPeer(hnode.PeerID, hnode.URL)

	<-ctx.Done()
	hnode.Close()
	if mem.Czar != nil {
		mem.Czar.Halt.RequestStop()
		<-mem.Czar.Halt.Done.Chan
	}
	return ctx.Err()
}

func (s *HermesNode) Init() error {
	cfg := s.cfg.RpcCfg
	if cfg == nil {
		cfg = rpc.NewConfig()
	}
	cfg.UseSimNet = s.cfg.UseSimNet
	if cfg.UseSimNet {
		cfg.TCPonly_no_TLS = true
	} else {
		cfg.TCPonly_no_TLS = s.cfg.TCPonly_no_TLS
	}
	cfg.ServerAddr = "127.0.0.1:0"
	if s.cfg.ServerHost != "" {
		cfg.ServerAddr = net.JoinHostPort(s.cfg.ServerHost, "0")
	}
	cfg.ServerAutoCreateClientsToDialOtherServers = true
	s.srv = rpc.NewServer("hermes_srv_"+s.name, cfg)
	s.rpccfg = cfg

	serverAddr, err := s.srv.Start()
	panicOn(err)

	cfg.ClientDialToHostPort = serverAddr.String()

	err = s.srv.PeerAPI.RegisterPeerServiceFunc("hermes", s.Start)
	panicOn(err)

	const preferExtant = true
	peerName := s.name
	s.MyPeer, err = s.srv.PeerAPI.StartLocalPeer(context.Background(), "hermes", "", nil, peerName, preferExtant)
	panicOn(err)
	s.URL = s.MyPeer.URL()
	s.PeerID = s.MyPeer.PeerID
	rpc.AliasRegister(s.PeerID, s.PeerID+" ("+s.name+")")

	//vv("HermesNode.Init() started '%v' with url = '%v'; s.PeerID = '%v'", s.name, s.URL, s.PeerID)

	return nil
}

func (s *HermesNode) Close() {
	s.halt.ReqStop.Close()
	s.srv.Close()
	<-s.halt.Done.Chan
}

func (s *HermesNode) Start(
	myPeer *rpc.LocalPeer,
	ctx0 context.Context,
	newCircuitCh <-chan *rpc.Circuit,

) (err0 error) {

	defer func() {
		//zz("%v: (%v) end of syncer.Start() inside defer, about the return/finish", s.name, myPeer.ServiceName())
		s.halt.Done.Close()
	}()

	//vv("%v: HermesNode.Start() top.", s.name)

	// vv() debug print convenience
	s.me = rpc.AliasDecode(s.PeerID)
	//vv("%v: ourID = '%v'; peerServiceName='%v';", s.name, myPeer.PeerID, myPeer.ServiceName())

	//rpc.AliasRegister(myPeer.PeerID, myPeer.PeerID+" ("+s.name+")")

	done0 := ctx0.Done()

	// centralize all peer incomming messages here, to avoid locking in a million places.
	arrivingNetworkFrag := make(chan *rpc.Fragment)
	// circuit reader goroutines report here when they exit (CR-D-72).
	cktGone := make(chan *rpc.Circuit)

	for {
		//zz("%v: top of select", s.name) // client only seen once, since peer_test acts as cli
		select {

		case renewal := <-s.OperatingLeaseRenewCh:
			s.setOperLease(renewal.Until)

			//vv("%v hermes see operating lease renewed until %v (in %v)", s.name, operLeaseUntilTm, time.Until(operLeaseUntilTm))

		case reply := <-s.UpcallMembershipChangeCh:
			s.applyMembershipChange(reply)
			//vv("%v hermes node sees membership change upcall: '%v'; now s.EpochV = '%v'; from '%v'", s.name, reply, s.EpochV, reply.CallFrom)

		case <-s.nextWakeCh:
			//vv("=================== nextWakeCh fired ================")
			s.checkCoordOrFollowerFailed()

		case tkt := <-s.writeReqCh:
			s.writeReq(tkt)

		case tkt := <-s.readReqCh:
			s.readReq(tkt)

		case frag := <-arrivingNetworkFrag:

			// RM (Reliable Membership) protocol, from the paper:
			// "a receiver drops any message tagged with a different
			// epoch_id than its local epoch_id." (Section 2.4, p203)
			// This is implemented below.
			switch frag.FragOp {

			case INVmsg:
				if !s.hasOperatingLease() {
					vv("%v: hermes node has no operating lease, ignoring INV (since %v)", s.name, time.Since(s.operLeaseUntil()))
					continue
				}
				//vv("unmarshal INVmsg")
				inv := &INV{}
				_, err := inv.UnmarshalMsg(frag.Payload)
				panicOn(err)
				if inv.EpochV.Equal(&s.EpochV) {
					err = s.recvInvalidate(inv)
					panicOn(err)
				}

			case VALIDATEmsg:
				if !s.hasOperatingLease() {
					vv("%v: hermes node has no operating lease, ignoring VALIDATE (since %v)", s.name, time.Since(s.operLeaseUntil()))
					continue
				}
				valid := &VALIDATE{}
				_, err := valid.UnmarshalMsg(frag.Payload)
				panicOn(err)
				if valid.EpochV.Equal(&s.EpochV) {
					err = s.recvValidate(valid)
					panicOn(err)
				}
			case ACKmsg:
				if !s.hasOperatingLease() {
					vv("%v: hermes node has no operating lease, ignoring ACK (since %v)", s.name, time.Since(s.operLeaseUntil()))
					continue
				}
				ack := &ACK{}
				_, err := ack.UnmarshalMsg(frag.Payload)
				panicOn(err)
				if ack.EpochV.Equal(&s.EpochV) {
					err = s.recvAck(ack)
					panicOn(err)
				}
			case 0:
				switch frag.Typ {
				case rpc.CallPeerStartCircuit:
					//vv("do stuff for new replica joining here. TODO.")
					continue
				case rpc.CallPeerTraffic:
					vv("TODO what means CallPeerTraffic here? frag = '%v'", frag)
					panic("wat?")
					continue
				}

				panic(fmt.Sprintf("unknown frag meaning: '%v'", frag.String())) //
			default:
				panic(fmt.Sprintf("unknown hermes message: not CallPeerStartCircuit and "+
					"not ACK, INV, or VALIDATE: frag.FragOp='%v'; frag='%v'", frag.FragOp, frag.String()))
			}

		// URL format: tcp://x.x.x.x:port/peerServiceName
		case pushToURL := <-s.pushToPeerURL:
			//zz("%v: sees pushToURL '%v'", s.name, pushToURL)

			//zz("%v: about to new up the server. pushToURL='%v'", s.name, pushToURL)
			var firstFrag *rpc.Fragment
			var errWriteDur time.Duration
			userString := ""
			remotePeerName := ""
			ckt, ctx, _, err := myPeer.NewCircuitToPeerURL("hermes-node", pushToURL, firstFrag, errWriteDur, userString, remotePeerName)

			//zz("%v: back from myPeer.NewCircuitToPeerURL(pushToURL: '%v'): err='%v'", s.name, pushToURL, err)
			panicOn(err)
			//zz("%v: got ckt = '%v' back from NewCircuitToPeerURL '%v'", s.name, ckt.Name, pushToURL)
			defer func() {
				//zz("%v: (ckt '%v') defer running; closing ckt for pushToURL.", s.name, ckt.Name)
				ckt.Close(err0)
			}()

			done := ctx.Done()
			_ = done

			for {
				//zz("%v: (ckt '%v'): top of select", s.name, ckt.Name)
				select {
				case frag := <-ckt.Reads:
					//zz("%v: (ckt '%v') got from ckt.Reads ->  '%v'", s.name, ckt.Name, frag.String())
					_ = frag

				case fragerr := <-ckt.Errors:
					//zz("%v: (ckt '%v') got error fragerr back: '%#v'", s.name, ckt.Name, fragerr)
					_ = fragerr
				case <-ckt.Halt.ReqStop.Chan:
					//zz("%v: (ckt '%v') ckt halt requested.", s.name, ckt.Name)
					return nil

				case <-done:
					//zz("%v: (ckt '%v') done seen", s.name, ckt.Name)
					return nil
				case <-done0:
					//zz("%v: (ckt '%v') done0 seen", s.name, ckt.Name)
					return nil
				case <-s.halt.ReqStop.Chan:
					//zz("%v: (ckt '%v') topp func halt.ReqStop seen", s.name, ckt.Name)
					return nil
				}
			}

		case ckt := <-cktGone:
			s.forgetCircuit(ckt)

			// new Circuit connection arrives: a replica joins the cluster.
		case ckt := <-newCircuitCh:

			s.ckt[ckt.RemotePeerID] = ckt
			//vv("%v: got from newCircuitCh! service '%v' sees new peerURL: '%v'; s.ckt sz=%v", s.name, myPeer.PeerServiceName, myPeer.URL(), len(s.ckt))

			// talk to this peer on a separate goro
			go func(ckt *rpc.Circuit) (err0 error) {

				ctx := ckt.Context
				//zz("%v: (ckt '%v') got incoming ckt", s.name, ckt.Name)

				defer func() {
					//zz("%v: (ckt '%v') defer running! finishing RemotePeer goro. stack = '%v'", s.name, ckt.Name, stack()) // seen on server
					ckt.Close(err0)
					select {
					case cktGone <- ckt:
					case <-s.halt.ReqStop.Chan:
					case <-done0:
					}
				}()

				//zz("%v: (ckt '%v') <- got new incoming ckt", s.name, ckt.Name)
				////zz("incoming ckt has RemoteCircuitURL = '%v'", ckt.RemoteCircuitURL())
				////zz("incoming ckt has LocalCircuitURL = '%v'", ckt.LocalCircuitURL())
				done := ctx.Done()

				for {
					select {
					case frag := <-ckt.Reads:
						//vv("%v: (ckt %v) ckt.Reads sees frag:'%s'; my PeerID='%v'", s.name, ckt.Name, frag, s.PeerID)
						// test failure scenarios that cause message loss
						// (equivalent to machine failure).
						if s.cfg.testScenario != nil {
							if frag.FragOp == VALIDATEmsg && s.cfg.testScenario["ignore VALIDATE"] {
								vv("testScenario: ignore VALIDATE => dropping '%v'", frag.String())
								continue
							}
							if frag.FragOp == ACKmsg && s.cfg.testScenario["ignore ACK"] {
								vv("testScenario: ignore ACK => dropping '%v'", frag.String())
								continue
							}
						}

						// centralize to avoid locking in a bajillion places
						arrivingNetworkFrag <- frag
					case fragerr := <-ckt.Errors:
						//zz("%v: (ckt '%v') fragerr = '%v'", s.name, ckt.Name, fragerr)
						_ = fragerr

					case <-ckt.Halt.ReqStop.Chan:
						//zz("%v: (ckt '%v') ckt halt requested.", s.name, ckt.Name)
						return

					case <-done:
						//zz("%v: (ckt '%v') done!", s.name, ckt.Name)
						return // server finishing on done!
					case <-done0:
						//zz("%v: (ckt '%v') done0!", s.name, ckt.Name)
						return
					case <-s.halt.ReqStop.Chan:
						//zz("%v: (ckt '%v') top func halt.ReqStop seen", s.name, ckt.Name)
						return
					}
				}

			}(ckt)

		case <-done0:
			//zz("%v: done0!", s.name)
			return rpc.ErrContextCancelled
		case <-s.halt.ReqStop.Chan:
			//zz("%v: halt.ReqStop seen", s.name)
			return rpc.ErrHaltRequested
		}
	}
	return nil
}

func (s *HermesNode) newFrag() (frag *rpc.Fragment) {
	frag = s.MyPeer.NewFragment()
	frag.Created = time.Now()
	frag.FromPeerName = s.name
	frag.SetUserArg("ClusterID", s.ClusterID)
	//vv("newFrag, Serial = %v", frag.Serial)
	return
}

// returns false if ctx has been cancelled, else true
func ctxLive(ctx context.Context) bool {
	select {
	case <-ctx.Done():
		return false
	default:
		return true
	}
}

// update dst by xor-ing src into dst.
func xorInto(dst *[64]byte, src *[64]byte) {
	for i := 0; i < 64; i++ {
		dst[i] ^= src[i]
	}
}

// xor64byte is a pure function that returns a xor b.
func xor64byte(a, b [64]byte) (r [64]byte) {
	r = a
	for i := 0; i < 64; i++ {
		r[i] ^= b[i]
	}
	return
}
