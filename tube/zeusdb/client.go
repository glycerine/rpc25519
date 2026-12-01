package zeusdb

import (
	"context"

	"github.com/glycerine/rpc25519/tube/dbclient"
)

func clientValue(v *dbclient.Record) *Value {
	if v == nil {
		return nil
	}
	return &Value{Key: v.Key, Val: v.Val, Vtyp: v.Vtyp, Hlc: v.Hlc}
}
func clientItem(v *Value) dbclient.Item {
	if v == nil {
		return dbclient.Item{}
	}
	return dbclient.Item{Record: &dbclient.Record{Key: v.Key, Val: v.Val, Vtyp: v.Vtyp, Hlc: v.Hlc}}
}

func (s *Service) clientRequest(ctx context.Context, q dbclient.Request) (dbclient.Reply, error) {
	if q.Scan != nil {
		var reply dbclient.Reply
		var scanErr error
		err := s.onLoop(ctx, func() { reply, scanErr = s.scan(*q.Scan) })
		if err != nil {
			return dbclient.Reply{}, err
		}
		return reply, scanErr
	}
	var tx Transaction
	positions := make([]int, 0, len(q.Ops))
	for _, op := range q.Ops {
		positions = append(positions, len(tx))
		action := Op{Key: op.Key, Value: clientValue(op.Value)}
		switch op.Kind {
		case "get":
			action.Kind = Get
		case "del":
			action.Kind = Delete
		case "put":
			action.Kind = Put
		case "add":
			action.Kind = Add
		case "check":
			action.Kind = Check
			action.Value = clientValue(op.Expect)
		case "cas":
			tx = append(tx, Op{Kind: Check, Key: op.Key, Value: clientValue(op.Expect)})
			action.Kind = Put
			if action.Value == nil {
				action.Kind = Delete
			}
		}
		tx = append(tx, action)
	}
	result, err := s.Transact(ctx, tx)
	if err != nil {
		return dbclient.Reply{}, err
	}
	reply := dbclient.Reply{Applied: result.Applied}
	for _, idx := range positions {
		if idx >= len(result.Before) {
			break
		}
		reply.Values = append(reply.Values, clientItem(result.Before[idx]))
	}
	return reply, nil
}

// scan samples validity and records in the same event-loop turn.
func (s *Service) scan(query dbclient.Scan) (dbclient.Reply, error) {
	if !s.leased() {
		return dbclient.Reply{}, ErrUnavailable
	}
	if !s.m.ready() {
		// Behind the view's barrier nothing is answered; see machine.barrier.
		return dbclient.Reply{}, dbclient.ErrScanPending
	}
	// A tentative deletion is absent from keys but still has an invalidation stamp.
	for key := range s.m.stamp {
		if query.Matches(key) && !s.m.readable([]string{key}) {
			return dbclient.Reply{}, dbclient.ErrScanPending
		}
	}
	result := dbclient.Reply{Applied: true}
	for key, value := range s.m.keys {
		if query.Matches(key) {
			result.Values = append(result.Values, clientItem(value))
		}
	}
	if !s.leased() {
		return dbclient.Reply{}, ErrUnavailable
	}
	return result, nil
}
