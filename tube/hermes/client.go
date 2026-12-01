package hermes

import (
	"context"
	"crypto/rand"
	"encoding/binary"

	"github.com/glycerine/rpc25519/tube/dbclient"
)

func clientValue(v *dbclient.Record) *Value {
	if v == nil {
		return nil
	}
	return &Value{Key: v.Key, Value: v.Val, Hlc: v.Hlc, Vtyp: v.Vtyp}
}
func clientItem(v *Value) dbclient.Item {
	if v == nil {
		return dbclient.Item{}
	}
	return dbclient.Item{Record: &dbclient.Record{Key: v.Key, Val: v.Value, Hlc: v.Hlc, Vtyp: v.Vtyp}}
}

func randomID() (uint64, error) {
	var id [8]byte
	if _, err := rand.Read(id[:]); err != nil {
		return 0, err
	}
	return binary.BigEndian.Uint64(id[:]), nil
}

func (s *Service) clientRequest(ctx context.Context, q dbclient.Request) (dbclient.Reply, error) {
	if q.Scan != nil {
		return s.replica.scan(*q.Scan)
	}
	op := q.Ops[0]
	id, err := randomID()
	if err != nil {
		return dbclient.Reply{}, err
	}
	req := Request{Key: op.Key, ID: id, Write: clientValue(op.Value), Expect: clientValue(op.Expect)}
	switch op.Kind {
	case "get":
		req.Kind = Read
	case "del", "put":
		req.Kind = Put
	case "cas":
		req.Kind = CAS
	case "cashlc":
		req.Kind = CAShlc
	case "add":
		req.Kind = FetchAdd
	}
	result, err := s.Do(ctx, req)
	return dbclient.Reply{Applied: !req.Kind.isCAS() || result.Swapped, Values: []dbclient.Item{clientItem(result.Before)}}, err
}

// A matching invalid cell can represent either an insertion or a deletion.
// Check it even when its tentative value is absent.
func (r *Replica) scan(query dbclient.Scan) (dbclient.Reply, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if !r.open() {
		return dbclient.Reply{}, ErrUnavailable
	}
	rows := dbclient.Reply{Applied: true}
	for k, c := range r.cells {
		if !query.Matches(k) {
			continue
		}
		if !c.valid {
			return dbclient.Reply{}, dbclient.ErrScanPending
		}
		if c.state.Value != nil {
			rows.Values = append(rows.Values, clientItem(c.state.Value))
		}
	}
	if !r.open() {
		return dbclient.Reply{}, ErrUnavailable
	}
	return rows, nil
}
