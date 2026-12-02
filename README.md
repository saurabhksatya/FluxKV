# FluxKV

FluxKV is a sharded Go key-value store with a RESP client interface. Any node accepts `SET`, `GET`, and `DEL` and routes them to the elected leader for the key's shard. `PING` and `INFO` operate locally. `INFO` includes local key and shard counts. Under `# Replication`, `leader_shard_ids` and `follower_shard_ids` list the local shard IDs in ascending order. An empty list appears as `[]`.

## Run three nodes

```sh
docker compose up --build
redis-cli -p 8000 SET demo hello
redis-cli -p 8001 GET demo
docker compose stop server1
redis-cli -p 8002 GET demo
docker compose start server1
```

The example uses 16 fixed shards and two followers per shard. Each of the three nodes has a persistent volume. After one node stops, the other two can elect leaders and continue serving every shard. Allow time for election and retry a transient availability error. Connect to a surviving endpoint if the client connection itself drops.

For local development, build with `go build -o fluxkv.exe .`. Start three processes with the same `config.yaml`, setting `SERVER_ID` to `server1`, `server2`, and `server3` respectively. The example binds the client ports 8000–8002 and peer ports 9000–9002 to localhost.

## Placement and replication

- The first 64 bits of SHA-256 of the key, modulo `shard_count`, select the shard. Rendezvous hashing of the shard ID and stable node IDs selects its voting members. The highest-ranked node has a shorter initial election timeout. Raft elections determine leadership after startup and failure.
- `replicas_per_shard` counts followers. A value of **2** creates three voters with a quorum of two. A value of **1** creates two voters and both must be reachable to commit. Availability depends on the majority for the particular shard.
- Each shard persists its term, vote, snapshot, log suffix and commit index before acknowledging the corresponding protocol step. The leader acknowledges a client mutation after a majority has stored it and the leader has committed and applied it. Reads also go through the replicated log. An isolated minority cannot acknowledge fresh operations.
- Every 100 committed entries, the shard compacts its log into a snapshot. A lagging member can install a committed snapshot and resume log replication. Rejoining nodes recover using their own persistent data directories.
- An interrupted command can return `TRYAGAIN` with an unknown outcome. The client can read back the key to resolve the result of a `SET`. Multi-key `DEL` is atomic within each shard. A failure across shards can leave a partial deletion.
- Configure `shard_count`, node IDs and `replicas_per_shard` at cluster creation. The on-disk topology fingerprint rejects changes to the voting layout on restart. Online membership changes require a coordinated migration. Preserve each node's volume and run one instance per node ID.
- Shard peer RPCs use HTTP on `peer_listen`; `peer_addr` is the address other nodes dial. Deploy peers on a trusted network. The supplied Docker configuration publishes only the RESP ports.

Legacy configurations with explicit `role: main` and `role: replica` continue to use the earlier in-memory, asynchronous gRPC replication mode. Start the sharded configuration as a new cluster and migrate existing keys before switching traffic.

## Verification

```sh
go test ./... -skip '^TestLoad$'
go test ./cluster -run TestPartitionFailoverAndRecovery -count=5
go vet ./...
```

The partition test severs both directions of the leader's peer network, exercises minority reads and writes, forces snapshot catch-up, stops a leader, and restarts all three voters from disk. The separate load benchmark expects a running server on port 8000.
