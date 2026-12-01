package zeusdb

import (
	"errors"
	"testing"
	"time"

	"github.com/glycerine/rpc25519/tube"
	"github.com/glycerine/rpc25519/tube/dbclient"
)

func TestClientScanFencesSpeculativeDeletes(t *testing.T) {
	m := cluster("a", "b")[0]
	s := &Service{member: &tube.RMember{}, m: m, observed: &m.roster, grant: tube.OperatingLeaseRenewal{Vers: m.roster.View, Until: time.Now().Add(time.Hour)}}
	// A speculative delete is already missing from keys but its stamp remains.
	m.stamp["ab"] = position{"a", 1}
	m.keys["b"] = &Value{Key: "b", Hlc: 9, Vtyp: 7}
	if _, err := s.scan(dbclient.Scan{Prefix: "a"}); !errors.Is(err, dbclient.ErrScanPending) {
		t.Fatal(err)
	}
	out, err := s.scan(dbclient.Scan{Start: "b"})
	if err != nil || len(out.Values) != 1 || out.Values[0].Record.Hlc != 9 {
		t.Fatal(out, err)
	}
	m.val["a"] = 1
	out, err = s.scan(dbclient.Scan{})
	if err != nil || len(out.Values) != 1 || out.Values[0].Record.Key != "b" {
		t.Fatal(out, err)
	}
	s.grant.Until = time.Time{}
	if _, err := s.scan(dbclient.Scan{}); !errors.Is(err, ErrUnavailable) {
		t.Fatal(err)
	}
}
