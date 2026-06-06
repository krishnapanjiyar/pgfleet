// Command pgfleet provisions, verifies, backs up, restores and failover-checks
// a fleet of containerised PostgreSQL instances.
package main

import (
	"fmt"
	"os"
)

var version = "0.1.0"

const usage = `pgfleet - PostgreSQL fleet management

Usage: pgfleet <command> [flags]

Commands:
  provision        start the primary, clone replicas from it
  verify           readiness, query, wal_level, role (and --wal integrity) on every node
  backup           physical base backup on the primary + pg_verifybackup
  restore          boot a scratch server from a snapshot and sanity-check it
  failover-check   split-brain, replica lag and promotion-candidate report
  bench            measure command latency against a synthetic mock cluster
  version

Common flags: -config fleet.json  -driver docker|mock  -workers N  -json  -log-level info
Exit status: 0 all checks passed, 1 a check failed, 2 usage or config error.
`

func main() {
	if len(os.Args) < 2 {
		fmt.Fprint(os.Stderr, usage)
		os.Exit(2)
	}
	cmd, args := os.Args[1], os.Args[2:]
	switch cmd {
	case "version", "-v", "--version":
		fmt.Println("pgfleet", version)
		return
	case "help", "-h", "--help":
		fmt.Print(usage)
		return
	}
	os.Exit(2)
}
