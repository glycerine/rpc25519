package zeusdb

import (
	"fmt"

	"github.com/glycerine/rpc25519/tube"
)

// Tube manifests keep the original gob field name Bytes. The containing map
// key identifies the record. Older manifests decode with a zero HLC.
type manifestValue struct {
	Bytes []byte
	Vtyp  uint64
	Hlc   tube.HLC
}

func (v *manifestValue) value(key string) *Value {
	if v == nil {
		return nil
	}
	return &Value{Key: key, Val: v.Bytes, Hlc: v.Hlc, Vtyp: v.Vtyp}
}

type manifest struct {
	Roster Roster
	Keys   map[string]*manifestValue
	Clock  tube.HLC
}

func decodeCheckpoint(b []byte) (Checkpoint, error) {
	var saved manifest
	if err := decode(b, &saved); err != nil {
		return Checkpoint{}, err
	}
	cp := Checkpoint{Roster: saved.Roster, Keys: make(map[string]*Value, len(saved.Keys)), Clock: saved.Clock}
	for key, v := range saved.Keys {
		cp.Keys[key] = v.value(key)
	}
	return cp, nil
}

func encodeCheckpoint(cp Checkpoint) ([]byte, error) {
	saved := manifest{Roster: cp.Roster, Keys: make(map[string]*manifestValue, len(cp.Keys)), Clock: cp.Clock}
	for key, v := range cp.Keys {
		if v == nil || v.Key != key {
			return nil, fmt.Errorf("invalid ZeusDB checkpoint record at %q", key)
		}
		saved.Keys[key] = &manifestValue{Bytes: v.Val, Vtyp: v.Vtyp, Hlc: v.Hlc}
	}
	return encode(saved)
}

// A pre-HLC store can be a recovery witness until its first new view is
// installed. Its outstanding slots use the old gob value layout as well.
func decodeLegacySlot(b []byte) (Slot, error) {
	var saved struct {
		Origin          string
		Seq, Generation uint64
		Patch           []struct {
			Key   string
			Value *manifestValue
		}
	}
	if err := decode(b, &saved); err != nil {
		return Slot{}, err
	}
	s := Slot{Origin: saved.Origin, Seq: saved.Seq, Generation: saved.Generation, Patch: make([]Change, 0, len(saved.Patch))}
	for _, c := range saved.Patch {
		s.Patch = append(s.Patch, Change{Key: c.Key, Value: c.Value.value(c.Key)})
	}
	return s, nil
}
