# FluxKV

FluxKV is a sharded key-value store written in Go. It accepts Redis Serialization Protocol (RESP) commands over TCP. Clients can connect to any node, which routes data commands to the elected leader for the relevant shard. Each shard uses Raft replication and keeps its state on disk.

## Run a three-node cluster

From the repository root, use Docker Compose to build the shared image and start all three nodes. Use `redis-cli` to write through one node and read through another.

```sh
docker compose build server1
docker compose up -d
redis-cli -p 8000 SET demo hello
redis-cli -p 8001 GET demo
redis-cli -p 8002 INFO
```

The first two client commands should return `OK` and `hello`. The supplied configuration uses 16 shards with three voters per shard, so the two remaining nodes can serve every shard after one node stops. Stop one node, repeat the read, and then restart it.

```sh
docker compose stop server1
redis-cli -p 8002 GET demo
docker compose start server1
```

Allow time for leader election and retry a transient availability error. If a client loses its connection, reconnect to a surviving endpoint. Each node has a named data volume that Compose retains across stops and ordinary `docker compose down` runs.

### Run from source

Use Go 1.25.3 or later. On Windows, build the binary in PowerShell.

```powershell
go build -o fluxkv.exe .
```

Run each command in a separate PowerShell terminal from the repository root.

```powershell
$env:SERVER_ID = "server1"; .\fluxkv.exe -config config.yaml
$env:SERVER_ID = "server2"; .\fluxkv.exe -config config.yaml
$env:SERVER_ID = "server3"; .\fluxkv.exe -config config.yaml
```

On Linux or macOS, build with `go build -o fluxkv .` and start each node with `SERVER_ID=server1 ./fluxkv -config config.yaml`, substituting `server2` and `server3` in the other terminals. The `-config` flag defaults to `config.yaml`. Without `SERVER_ID`, FluxKV starts the first server listed in that file.

The local configuration binds client ports 8000–8002 and peer ports 9000–9002 to loopback. Compose publishes the same client port numbers and keeps peer traffic on its internal network.

## Commands

| Command | Behavior in sharded mode |
| --- | --- |
| `SET key value` | Stores or replaces a string value and returns `OK`. |
| `GET key` | Returns the value or a RESP null bulk string for a missing key. |
| `DEL key [key ...]` | Returns the number of keys removed. Deletion is atomic within each shard. A failure across shards can leave a partial deletion. |
| `PING` | Returns `PONG` from the connected node. |
| `INFO` | Reports local process statistics, `total_keys`, and shard placement. |

`INFO` lists the node's shard counts as `leader_shards` and `follower_shards` under `# Replication`. The corresponding `leader_shard_ids` and `follower_shard_ids` lists are sorted in ascending order and appear as `[]` when empty. `total_keys` counts the keys in the shards hosted by that node, including follower copies.

## Configuration and replication

| YAML setting | Meaning |
| --- | --- |
| `shard_count` | Fixed, positive number of shards. |
| `replicas_per_shard` | Number of followers per shard, from zero through the number of nodes minus one. Each shard has one additional voter for the leader. |
| `data_dir` | Root for persistent shard state. Defaults to `data`. Each node uses its own subdirectory. |
| `server[].id` | Unique, stable node ID selected at startup by `SERVER_ID`. |
| `server[].listen` | TCP address for RESP clients. |
| `server[].peer_listen` | Bind address for the node's peer HTTP listener. |
| `server[].peer_addr` | Unique address other nodes use to reach that listener. Keep peer traffic on a trusted network. |

- The first 64 bits of the key's SHA-256 hash, modulo `shard_count`, select its shard. Rendezvous hashing of the shard ID and stable node IDs selects its voters. FluxKV spreads preferred leadership across the eligible voters. Each shard elects its own leader, and a caught-up preferred voter can regain leadership after rejoining.
- A shard needs a majority of its voters to serve data commands. With two followers, two of three voters form a quorum. With one follower, both voters are required. A leader returns success after a majority has stored the log entry and the leader has committed and applied it. `GET` also goes through the replicated log.
- Each shard persists its term, vote, snapshot, log suffix, and commit index. When at least 100 entries have been committed since the previous snapshot, the shard compacts them into a new snapshot. A lagging voter can install the snapshot and then catch up on the remaining log.
- During an election or a loss of quorum, data commands can return `CLUSTERDOWN` or `TRYAGAIN`. A `TRYAGAIN` response can leave a write's outcome unknown. Read the key after service recovers to check its current value.
- Set the shard count, replica count, and node IDs at cluster creation. A topology fingerprint protects the stored voting layout on restart. Membership is fixed, so preserve each node's data directory and run one instance per node ID.

Legacy configurations use `replication_factor` and the explicit roles `main` and `replica` for in-memory, asynchronous gRPC replication. To switch to sharded mode, start a new cluster and migrate existing keys before switching traffic.

## Verification

```sh
go test ./... -skip '^TestLoad$'
go test ./cluster -run '^TestPartitionFailoverAndRecovery$' -count=5
go vet ./...
```

The partition test exercises minority reads and writes, majority failover, snapshot catch-up, leadership handoff, and recovery of all three voters from disk.

### k6 scenarios

Install `k6` and make sure it is on your `PATH`. Run the fixture from the repository root. It starts its own three-node cluster on loopback with temporary data, runs k6, and cleans up afterward.

```sh
go run ./loadtest/fixture mixed
go run ./loadtest/fixture all
```

| Scenario | Coverage |
| --- | --- |
| `mixed` | Concurrent cross-node writes, reads, and deletes across eight shards, including empty and binary string values. |
| `hot` | Concurrent writes, reads, and deletes against one key. |
| `late` | A late voter's snapshot catch-up and recovery after a restart. |
| `partition` | An isolated leader, continued writes on the majority, catch-up after healing, and failover. |
| `write` | Sustained writes across eight shards. Defaults to 10 virtual users for 30 seconds. Set `VUS` and `DURATION` to override them. |

To run k6 yourself, start `go run ./loadtest/fixture serve mixed` with the desired scenario and run the printed command from a second terminal. Stop the fixture with Ctrl+C when finished. Each scenario checks command replies and fails on an unexpected result, including a `TRYAGAIN` during a leadership change. The `flux_command_duration` metric measures HTTP request time through the fixture, including its RESP round trip.

The separate Go load test sends `SET` requests to an already running FluxKV endpoint at `127.0.0.1:8000` and reports throughput and latency. Run it against a test cluster because it writes data.

```sh
go test -count=1 -v ./loadtest -run '^TestLoad$' -timeout 60s
```
