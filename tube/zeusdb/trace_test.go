package zeusdb

import (
	"encoding/json"
	"io"
	"os"
	"testing"
)

// TestPipelineTrace emits the state of the real packet handlers at their
// boundaries when called by proof/check.sh. Integral values fit one byte.
func TestPipelineTrace(t *testing.T) {
	var sink io.Writer = io.Discard
	if path := os.Getenv("ZEUSDB_PIPE_TRACE"); path != "" {
		f, err := os.Create(path)
		if err != nil {
			t.Fatal(err)
		}
		defer f.Close()
		sink = f
	}
	ms := cluster("a", "b")
	a, b := ms[0], ms[1]
	for _, m := range ms {
		for _, k := range []string{"x", "y"} {
			m.keys[k] = &Value{Key: k, Val: []byte{0}, Vtyp: 7}
		}
	}
	type observation struct {
		Accepted, Validated uint64
		Values              [2]int
		Ready               [2]bool
	}
	var calls []*call
	enc := json.NewEncoder(sink)
	record := func(event string) {
		row := struct {
			Event    string
			Replicas [2]observation
			Replies  int
		}{Event: event}
		for i, m := range ms {
			r := &row.Replicas[i]
			r.Accepted = m.seen["a"]
			r.Validated = m.val["a"]
			for j, k := range []string{"x", "y"} {
				r.Values[j] = int(m.keys[k].Val[0])
				r.Ready[j] = m.readable([]string{k})
			}
		}
		for _, c := range calls {
			row.Replies += len(c.result)
		}
		if err := enc.Encode(row); err != nil {
			t.Fatal(err)
		}
	}
	record("init")
	delta := &Value{Val: []byte{1}, Vtyp: 7}
	calls = append(calls, submit(t, a, Transaction{{Add, "x", delta}, {Add, "y", delta}}))
	record("issue-both")
	calls = append(calls, submit(t, a, Transaction{{Add, "y", delta}}))
	record("issue-y")
	partial := a.packet("b")
	partial.Slots = partial.Slots[:1]
	b.receive(partial)
	record("inv")
	b.receive(partial)
	record("duplicate")
	a.receive(b.packet("a"))
	record("ack")
	b.receive(a.packet("b"))
	record("inv-val")
	a.receive(b.packet("a"))
	record("ack")
	b.receive(a.packet("b"))
	record("val")
	if len(calls[0].result) != 1 || len(calls[1].result) != 1 || !b.readable([]string{"x", "y"}) {
		t.Fatal("incomplete pipeline trace")
	}
}
