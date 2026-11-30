package revamp

import (
	"bytes"
	"context"
	"encoding/gob"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/glycerine/rpc25519/tube"
)

type captureACK struct{ sent chan Message }

func (c captureACK) Send(_ context.Context, _ string, m Message) error { c.sent <- m; return nil }
func (captureACK) Call(context.Context, string, string, Request) (Result, bool, error) {
	return Result{}, false, errors.New("unexpected client call")
}
func (captureACK) Snapshot(context.Context, string, string, tube.RMVersionTuple) (SnapshotReply, error) {
	return SnapshotReply{}, errors.New("unexpected snapshot")
}

func post(t *testing.T, s *Service, in wireCall) *httptest.ResponseRecorder {
	t.Helper()
	var body bytes.Buffer
	if err := gob.NewEncoder(&body).Encode(in); err != nil {
		t.Fatal(err)
	}
	rec := httptest.NewRecorder()
	s.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/", &body))
	return rec
}

func TestHTTPFollowerSendsDirectVotes(t *testing.T) {
	f := newFixture(t, "a", "b", "c")
	a, c := f.nodes["a"], f.nodes["c"]
	tr := captureACK{make(chan Message, 4)}
	b := &Service{replica: f.nodes["b"], transport: tr, sender: context.Background(), out: map[string]*peerQueue{}}
	q := Request{ID: 1, Kind: Put, Write: Bytes("binary\xff")}
	a.Try(q)
	invs := a.Tick()
	c.Deliver(packetTo(t, invs, "c", Invalidate))
	rec := post(t, b, wireCall{Method: "deliver", To: "b", Msg: packetTo(t, invs, "b", Invalidate)})
	if rec.Code != http.StatusOK {
		t.Fatal(rec.Code)
	}
	b.writers.Wait()
	close(tr.sent)
	var votes []Message
	for m := range tr.sent {
		votes = append(votes, m)
	}
	// Withhold every message addressed to A. B's independent outbound
	// HTTP request to C must suffice to unblock C.
	vote := packetTo(t, votes, "c", Acknowledge)
	if vote.From != "b" {
		t.Fatal(vote)
	}
	c.Deliver(vote)
	requireResult(t, c, Request{ID: 2}, Result{Before: q.Write})
	if got := post(t, b, wireCall{Method: "try", To: "previous-b", Request: q}).Code; got != http.StatusConflict {
		t.Fatal("reused endpoint accepted stale destination", got)
	}
}

func TestEarlyValidationReplay(t *testing.T) {
	f := newFixture(t, "a", "b", "c")
	a, b, c := f.nodes["a"], f.nodes["b"], f.nodes["c"]
	q := Request{ID: 1, Kind: Put, Write: Bytes("x")}
	a.Try(q)
	invs := a.Tick()
	inv := packetTo(t, invs, "c", Invalidate)
	early := inv
	early.Kind = Validate
	early.Log = nil
	c.Deliver(early)
	c.Deliver(inv)
	if _, done, _ := c.Try(Request{ID: 2}); done {
		t.Fatal("VAL accepted before INV")
	}
	// Lose all subsequent VALs and first ACKs. A and B remain alive.
	b.Deliver(packetTo(t, invs, "b", Invalidate))
	replay := c.Tick()
	for _, m := range replay {
		replies := f.nodes[m.To].Deliver(m)
		c.Deliver(packetTo(t, replies, "c", Acknowledge))
	}
	requireResult(t, c, Request{ID: 2}, Result{Before: q.Write})
}
