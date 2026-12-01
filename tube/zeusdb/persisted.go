package zeusdb

import "fmt"

// A Tube manifest is the gob encoding of a Checkpoint. gob cannot carry a
// nil map element, and a record must sit under its own key.
func encodeCheckpoint(cp Checkpoint) ([]byte, error) {
	for key, v := range cp.Keys {
		if v == nil || v.Key != key {
			return nil, fmt.Errorf("invalid ZeusDB checkpoint record at %q", key)
		}
	}
	return encode(cp)
}

func decodeCheckpoint(b []byte) (Checkpoint, error) {
	var cp Checkpoint
	if err := decode(b, &cp); err != nil {
		return Checkpoint{}, err
	}
	for key, v := range cp.Keys {
		if v == nil || v.Key != key {
			return Checkpoint{}, fmt.Errorf("invalid ZeusDB checkpoint record at %q", key)
		}
	}
	if cp.Keys == nil {
		cp.Keys = map[string]*Value{}
	}
	return cp, nil
}
