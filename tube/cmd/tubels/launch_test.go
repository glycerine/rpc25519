package main

import (
	"bytes"
	"strings"
	"testing"

	"github.com/glycerine/rpc25519/tube"
)

func TestServerStanzaEndsWithLocalLaunches(t *testing.T) {
	for bits, want := range []string{"", "zeus", "hermes", "zeus, hermes"} {
		for _, circuits := range []bool{false, true} {
			var out bytes.Buffer
			printServer(&out, &tube.Inspection{ServersLaunched: uint32(bits)}, circuits, false)
			s := out.String()
			if want == "" {
				if strings.Contains(s, "servers launched:") {
					t.Fatal(s)
				}
			} else if !strings.HasSuffix(s, "   servers launched: "+want+"\n") {
				t.Fatal(s)
			}
		}
	}
}
