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

## Core commands

All commands read `fleet.json` (see [`examples/fleet.json`](examples/fleet.json)). Exit status: `0` all
checks passed, `1` a check failed, `2` usage/config error. Human table on stdout (`-json` for machines),
JSON logs on stderr.

```sh
export PGFLEET_PASSWORD=...                 # superuser + replication password
pgfleet provision      -config fleet.json   # primary first, then replicas cloned via pg_basebackup -R
pgfleet verify         -config fleet.json -wal
pgfleet backup         -config fleet.json   # prints snapshot=snap-20260102T030405Z
pgfleet restore        -config fleet.json -snapshot snap-20260102T030405Z
pgfleet failover-check -config fleet.json -max-lag-bytes 16777216
```

| Command | What it does |
|---|---|
| `provision` | Creates a Docker network, starts the primary with `wal_level=replica`, `archive_mode=on`, replication slots; creates the `replicator` role + `pg_hba` entry; clones replicas in parallel with `pg_basebackup -R -X stream`. |
| `verify` | Per node: `pg_isready`, `SELECT 1`, `wal_level`, and that `pg_is_in_recovery()` matches the configured role. `-wal` additionally decodes every WAL record from the last checkpoint's REDO location to the current flush/receive LSN with `pg_waldump`. |
| `backup` | `pg_basebackup -X stream` on the primary into `backup_dir`, then `pg_verifybackup` against the manifest checksums. |
| `restore` | Boots a throw-away server from the snapshot, waits for readiness, runs `SELECT 1`, asserts recovery finished, and removes the container (`-keep` to inspect it). Names containing `/` are rejected. |
| `failover-check` | Detects **split-brain** (more than one writable node), no primary, detached replicas (`pg_stat_replication`), replay lag in bytes (LSN arithmetic across the 4 GiB boundary), and names the best **promotion candidate**. |

Drivers: `-driver docker` (default) or `-driver mock`, an in-memory cluster that understands exactly the
commands `pgfleet` issues — useful for demos and CI without Docker:

```sh
pgfleet verify -config examples/fleet.json -driver mock -wal
```

## License

MIT
