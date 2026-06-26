# pgfleet — PostgreSQL fleet provisioning & verification CLI

A small, dependency-free Go CLI that provisions, configures and **verifies** a fleet of containerised
PostgreSQL instances on Linux: replication setup, snapshot backups, WAL integrity checks, restore
validation and failover-readiness (split-brain / replica-lag) checks. Every command runs its per-node
work in parallel on a goroutine worker pool and emits structured JSON logs.

```
go install github.com/krishnapanjiyar/pgfleet/cmd/pgfleet@latest
```

## Why this exists

"Is my database fleet actually recoverable?" is usually answered by hope. Backups that were never
restored, replicas that silently detached, and a second node that quietly became writable are the
failures that turn an outage into data loss. `pgfleet` turns each of those into a command with an exit
code, so it can run from cron, CI, or a pre-maintenance runbook:

| Question | Command |
|---|---|
| Can I stand the cluster up from nothing? | `pgfleet provision` |
| Is every node up, correctly configured, and in its intended role? | `pgfleet verify [--wal]` |
| Do I have a backup that passes its manifest checksums? | `pgfleet backup` |
| Does that backup actually boot? | `pgfleet restore --snapshot <name>` |
| If the primary died now, could I promote a replica safely? | `pgfleet failover-check` |

## Install

Requires Go 1.22+ and, for the real driver, Docker on Linux.

```sh
git clone https://github.com/krishnapanjiyar/pgfleet && cd pgfleet
make build          # -> bin/pgfleet
make test           # unit + mock-cluster integration tests (race detector on)
```

## License

MIT
