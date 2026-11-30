package revamp

import "testing"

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
