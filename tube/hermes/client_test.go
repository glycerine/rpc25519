package hermes

import (
	"errors"
	"testing"

	"github.com/glycerine/rpc25519/tube/dbclient"
)

func TestClientScanRequiresValidatedKeysAndLease(t *testing.T) {
	f := newFixture(t, "a", "b")
	r := f.nodes["a"]
	// A deleted or newly inserted key may still be invalid.
	r.cell("ab").valid = false
	if _, err := r.scan(dbclient.Scan{Prefix: "a"}); !errors.Is(err, dbclient.ErrScanPending) {
		t.Fatal(err)
	}
	r.cell("b").state.Value = &Value{Key: "b", Vtyp: 77, Hlc: 7}
	snap, err := r.scan(dbclient.Scan{Start: "b"})
	if err != nil || len(snap.Values) != 1 || snap.Values[0].Record.Vtyp != 77 {
		t.Fatal(snap, err)
	}
	r.cell("ab").valid = true
	snap, err = r.scan(dbclient.Scan{})
	if err != nil || len(snap.Values) != 1 || snap.Values[0].Record.Key != "b" {
		t.Fatal(snap, err)
	}
	f.now = f.v.View.CzarLeaseUntilTm
	if _, err := r.scan(dbclient.Scan{}); !errors.Is(err, ErrUnavailable) {
		t.Fatal(err)
	}
}
