# RabbitMQ Cluster

A RabbitMQ cluster is a group of nodes (servers) that work together as a single logical broker.

Clustering provides:

- **High availability** — if one node fails, surviving nodes continue serving clients.

    > Whether messages are also protected depends on the queue type (see [What Clustering Replicates](#what-clustering-replicates)).

- **Scalability** — client connections and queues can be spread across multiple nodes to handle higher loads.

## What Clustering Replicates

RabbitMQ automatically replicates **cluster metadata** across all nodes. However, **message replication** depends on the queue type:

| Data | Replicated? |
|---|---|
| Exchanges, bindings, queue definitions, users, virtual hosts, permissions, policies | Yes — on every node |
| Classic queue messages | No — stored on a single node |
| Quorum queue messages | Yes — across queue members |
| Stream messages | Yes — across configured replicas |

If the node hosting a classic queue goes offline, that queue becomes unavailable until the node recovers. Quorum queues and streams continue operating as long as a majority of their members remain available.

<img src="../pics/cluster-diag.png" alt="RabbitMQ cluster" width="750">

Two common misconceptions:

- **Client connections do not migrate automatically.** If a node fails, its clients must reconnect to a surviving node.

- **Adding nodes does not speed up a single queue.** Each queue has one leader that handles writes, and replication adds overhead. Scaling comes from spreading many queues across the cluster.

## Node Names

Each RabbitMQ node is identified by a unique **node name** consisting of a prefix and a hostname, separated by `@`. RabbitMQ supports two naming modes:

| Mode                 | Example                            | When to use |
|----------------------|------------------------------------|-------------|
| Short name (default) | `rabbit@node1`                     | Single-network clusters where short hostnames are resolvable |
| Long name            | `rabbit@node1.messaging.svc.local` | Kubernetes, multi-domain, or any environment using FQDNs |

To use long names, set `RABBITMQ_USE_LONGNAME=true`. CLI tools must also use long names (`rabbitmqctl --longnames`). Short and long naming modes **cannot be mixed** within a cluster.

- The prefix is `rabbit` by default and can be changed via the `RABBITMQ_NODENAME` environment variable.
- The hostname must be resolvable by all other nodes in the cluster.
- Node names must be **unique** within a cluster. If multiple nodes run on the same host (common in development), use different prefixes (e.g., `rabbit1@hostname` and `rabbit2@hostname`) and configure separate listening ports and data directories.

Nodes identify and contact each other using these names. CLI tools (like `rabbitmqctl`) also use node names to address specific nodes.

## Erlang Cookie

RabbitMQ nodes authenticate with each other using an **Erlang cookie** — a shared secret string that all nodes in the cluster must have in common. If the cookies do not match, nodes cannot communicate or join the cluster.

| Method               | Details |
|----------------------|---------|
| Server cookie file   | `/var/lib/rabbitmq/.erlang.cookie` on Linux |
| CLI cookie file      | `~/.erlang.cookie` for the user executing CLI tools |
| Environment variable | `RABBITMQ_ERLANG_COOKIE` (commonly used in containers) |

Key points:

- All cluster nodes **and** CLI tools must use the same cookie.
- The cookie file must be readable only by its owner (permissions `400` or `600`).
- If no cookie is configured, Erlang generates a random one — which means nodes will have different cookies and cannot cluster.
- The cookie authenticates inter-node connections (called Erlang distribution) but does **not** encrypt the traffic.

> **Tip:** For production, prefer securely provisioned cookie files or secrets over plaintext environment variables.

## Cluster Formation

A RabbitMQ cluster can be formed [manually](18-manual-cluster-formation.md) using `rabbitmqctl` commands or automatically using [peer discovery](19-peer-discovery.md) mechanisms. Without peer discovery, a newly initialized node starts as a standalone broker with its own metadata store.

When a node joins an existing cluster, the following steps occur:

1. **Contact and authentication** — The joining node contacts an existing cluster member using its node name and authenticates using the Erlang cookie.
2. **Local state preparation** — The joining node resets its existing broker state in preparation for joining.
3. **Cluster membership and metadata synchronization** — The node becomes a member of the cluster and receives a copy of the cluster metadata (as described in [What Clustering Replicates](#what-clustering-replicates)).
4. **Cluster operation** — The node begins participating in the cluster, accepting client connections and performing messaging operations.

> **Note:** Starting with RabbitMQ 4.1, `rabbitmqctl join_cluster` automatically performs the necessary preparation. Earlier versions require explicit application stop, reset and restart commands.

> **Warning:** Joining an existing cluster discards the joining node's previous broker data. Existing queue contents are not merged into the cluster.

The resulting cluster is **fully connected** — every node maintains a direct connection to every other node. The node used to form the cluster does not become a permanent master; all nodes are peers (although individual quorum queues have elected leaders).

<img src="../pics/cluster-formation.png" alt="segment" width="650">

## Cluster Networking

Cluster nodes communicate over several TCP ports. These must be open between all nodes and accessible to clients:

| TCP port | Purpose |
|----------|---------|
| 4369     | Erlang Port Mapper Daemon (EPMD) — node discovery |
| 25672    | Inter-node communication (Erlang distribution) |
| 5672     | AMQP client connections |
| 15672    | Management HTTP API and UI (when enabled) |

> **Note:** RabbitMQ clustering is designed for reliable networks with low, LAN-like latency. Do not cluster nodes across high-latency links (e.g., across regions).

---

[← Previous: Consistent Hashing Exchange](16-consistent-hashing-exchange.md) | [Next: RabbitMQ Manual Cluster Formation →](18-manual-cluster-formation.md)
