package dbclient

import (
	"context"
	"errors"
	"testing"
)

func TestWireValidation(t *testing.T) {
	for _, tc := range []struct {
		db string
		q  Request
	}{
		{Zeus, Request{}}, {Zeus, Request{Ops: []Op{{Kind: "get"}}, Scan: &Scan{}}},
		{Hermes, Request{Ops: []Op{{Kind: "get"}, {Kind: "del"}}}},
		{Zeus, Request{Ops: []Op{{Kind: "cashlc"}}}}, {Hermes, Request{Ops: []Op{{Kind: "check"}}}},
		{Zeus, Request{Ops: []Op{{Kind: "unknown"}}}}, {Hermes, Request{Ops: []Op{{Kind: "put"}}}},
		{Zeus, Request{Ops: []Op{{Kind: "add", Expect: &Record{}}}}}, {Hermes, Request{Ops: []Op{{Kind: "get", Value: &Record{}}}}},
	} {
		if err := tc.q.Validate(tc.db); err == nil {
			t.Fatalf("accepted %+v", tc)
		}
	}
	req := Request{Ops: []Op{{Kind: "check"}, {Kind: "put", Value: &Record{}}}}
	if err := (Reply{Values: []Item{{}}}).validate(req); err != nil {
		t.Fatal(err)
	}
	for _, bad := range []Reply{{Applied: true}, {Applied: true, Values: []Item{{}}}, {Values: []Item{{}, {}, {}}}} {
		if bad.validate(req) == nil {
			t.Fatalf("accepted malformed reply %+v", bad)
		}
	}
	if (Reply{Values: []Item{{}}}).validate(Request{Scan: &Scan{}}) == nil {
		t.Fatal("accepted absent scan row")
	}
}

func TestWaitOnlyForPendingScan(t *testing.T) {
	count := 0
	fn := func(context.Context, Request) (Reply, error) {
		count++
		if count == 1 {
			return Reply{}, ErrScanPending
		}
		return Reply{Applied: true}, nil
	}
	if _, err := executeRequest(t.Context(), Request{Scan: &Scan{}}, fn); err != nil || count != 2 {
		t.Fatal(err, count)
	}
	count = 0
	if _, err := executeRequest(t.Context(), Request{Ops: []Op{{Kind: "add"}}}, fn); !errors.Is(err, ErrScanPending) || count != 1 {
		t.Fatal(err, count)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	count = 0
	if _, err := executeRequest(ctx, Request{Scan: &Scan{}}, fn); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}
