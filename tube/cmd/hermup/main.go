// Command hermup explores and updates a running Hermes database.
package main

import (
	"os"

	"github.com/glycerine/rpc25519/tube/dbclient"
	"github.com/glycerine/rpc25519/tube/kvrepl"
)

func main() { os.Exit(kvrepl.Main(dbclient.Hermes, "hermup")) }
