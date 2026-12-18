# Federation

Everything covered so far — [clustering](17-cluster.md), [quorum queues](20-quorum-queues.md), and [streams](21-streams.md) — works within a **single cluster**. All nodes share the same Erlang cookie, run compatible versions, and must be connected over a low-latency network (LAN).

But what happens when you have **separate clusters** — in different data centers, cloud regions, or organizations — that need to exchange messages? Clustering across these locations is [not recommended](https://www.rabbitmq.com/docs/clustering#network-partitions) because RabbitMQ clustering assumes a reliable, low-latency network. High latency and network interruptions can cause partitions that affect cluster availability.

**Federation** solves this. It connects independent brokers or clusters over standard AMQP connections, allowing messages to flow between them without merging them into one cluster.

## Clustering vs. Federation

| | Clustering | Federation |
|---|---|---|
| **Network** | Requires LAN (low latency, reliable) | Works over WAN (tolerates latency and failures) |
| **Protocol** | Erlang distribution | AMQP (same as application connections) |
| **Administration** | Single shared cluster | Independent brokers with separate users and permissions |
| **Versioning** | All nodes must run compatible RabbitMQ/Erlang versions | Brokers can run different versions |
| **Replication** | Automatic metadata sync across all nodes | Messages forwarded on demand via federation links |
| **Setup** | `rabbitmqctl join_cluster` | Plugin + upstream definitions + policies |

> **When to use which:** Use clustering for nodes in the same data center that need to act as one broker. Use federation when clusters are in different locations, owned by different teams, or connected over unreliable networks.

## How It Works

Federation introduces three key terms:

- **Upstream** — The remote broker or cluster that is the source of messages. Defined by an AMQP connection URI (e.g., `amqp://remote-host`).
- **Downstream** — The local broker or cluster that receives the messages. All federation configuration happens on the downstream.
- **Policy** — A rule on the downstream that selects which exchanges or queues should be federated and which upstream to connect to.

When a policy matches an exchange or queue, RabbitMQ creates a **federation link** — a standard AMQP connection from the downstream to the upstream. Messages then flow from the upstream to the downstream over this link. If the connection drops, the link automatically reconnects and resumes.

The upstream does not need any special configuration — it just needs to allow AMQP connections with the appropriate user permissions.

<img src="../pics/federation.png" alt="segment" width="750">

## Two Types of Federation

### Federated Exchanges

A federated exchange **copies** messages published to the matching exchange on the upstream and delivers them to the downstream. It is a **one-way replication** of message flow.

**Example:** Cluster A (US) has an `events` exchange. Cluster B (EU) declares a federated `events` exchange pointing to Cluster A as an upstream. When a producer publishes to `events` on Cluster A, the message is automatically forwarded to `events` on Cluster B, where local consumers can process it.

This is useful for:
- Distributing published messages to multiple regions
- Allowing local consumers to read from a local copy of a remote exchange

Internally, RabbitMQ creates an **internal queue on the upstream** broker to buffer messages for the downstream. Downstream binding information is propagated to the upstream asynchronously, so the upstream only forwards messages that match a downstream binding.

> **Note:** Because binding propagation is asynchronous, there may be a brief delay after adding or removing a binding before the upstream reflects the change.

### Federated Queues

A federated queue **moves** messages from an upstream queue to the downstream. Unlike federated exchanges, which copy messages, federated queues transfer them — once a message moves downstream, it is no longer on the upstream.

Messages are pulled from the upstream only when **all three conditions** are met:

1. The **downstream** queue has consumers that need messages.
2. The **downstream** queue has run out of local messages.
3. The **upstream** queue has spare messages that are not being consumed by its own local consumers.

This means local consumers are always preferred. Federation only kicks in when there is unmet demand downstream and excess supply upstream.

**Example:** Cluster A and Cluster B both have an `orders` queue. When consumers are connected to both clusters, each cluster processes its own local messages. If all consumers on Cluster A disconnect and messages pile up, the downstream (Cluster B) pulls those spare messages to its local consumers.

<img src="../pics/federated-queues.png" alt="segment" width="750">

This is useful for:
- Balancing workloads across geographically distributed clusters
- Draining messages from a cluster that has lost its consumers

| | Federated Exchanges | Federated Queues |
|---|---|---|
| **Message behavior** | Copies messages | Moves messages |
| **Direction** | Upstream → downstream (push) | Upstream → downstream (pull) |
| **Trigger** | Messages published upstream | Downstream consumer demand + upstream spare messages |
| **Relationship** | One upstream, one or more downstreams | Bidirectional — each side can be upstream and downstream |
| **Loop prevention** | `max-hops` (default: 1) | Demand-driven (no hop limit) |
| **Use case** | Distributed pub/sub across sites | Distributed workload balancing |

## Setting Up Federation

Federation requires the `rabbitmq_federation` plugin. The setup is done entirely on the **downstream** broker.

### 1. Enable the Plugin

Enable the federation plugin on every node of the downstream cluster:

```sh
rabbitmq-plugins enable rabbitmq_federation
rabbitmq-plugins enable rabbitmq_federation_management
```

The `rabbitmq_federation_management` plugin adds a **Federation** tab to the management UI for monitoring link status.

### 2. Define an Upstream

An upstream tells the downstream broker how to connect to the remote broker:

```sh
rabbitmqctl set_parameter federation-upstream my-upstream \
    '{"uri":"amqp://user:password@remote-host", "expires":3600000}'
```

- `uri` — The AMQP connection string to the upstream broker.
- `expires` — Time in milliseconds before the internal upstream queue is auto-deleted due to inactivity. When you federate an exchange, RabbitMQ creates a temporary queue on the upstream to buffer messages for the downstream. If the downstream disconnects, this queue continues to hold messages for the `expires` duration (1 hour in this example), giving the downstream time to reconnect without losing buffered messages. After that period, the queue is deleted. This parameter applies to **exchange federation only** — queue federation does not create an internal queue.

### 3. Apply a Policy

A policy selects which exchanges or queues should be federated. Use whichever policy type matches your use case — you do not need both.

**Federate exchanges** matching the pattern `^federated\.`:

```sh
rabbitmqctl set_policy federate-exchanges \
    '^federated\.' \
    '{"federation-upstream-set":"all"}' \
    --apply-to exchanges
```

**Federate queues** matching the pattern `^federated\.`:

```sh
rabbitmqctl set_policy federate-queues \
    '^federated\.' \
    '{"federation-upstream-set":"all"}' \
    --apply-to queues
```

- `'^federated\.'` — A regex pattern that matches exchange or queue names starting with `federated.`.
- `federation-upstream-set: all` — Uses the built-in `all` set, which includes every defined upstream. For more control, you can create named upstream sets.
- `--apply-to` — Specifies whether the policy applies to `exchanges`, `queues`, or `all`.

### 4. Verify the Link

Check that federation links are running on the current node:

```sh
rabbitmqctl federation_status
```

This lists all federation links on the target node, including their type (`exchange` or `queue`), upstream name, and state (`running`, `starting`, or `shutdown`). For a cluster-wide view, use the management UI under **Admin → Federation Status** or the HTTP API (`GET /api/federation-links`).

## Federation and the Shovel Plugin

RabbitMQ provides another plugin for moving messages between brokers: the **Shovel**. While both solve similar problems, they work differently:

| | Federation | Shovel |
|---|---|---|
| **Abstraction** | High-level — works with exchanges and queues by name | Low-level — explicitly moves messages from a source queue to a destination exchange |
| **Configuration** | Policy-based (matches patterns) | Per-shovel (each transfer is defined individually) |
| **Direction** | Exchange federation: push; queue federation: pull on demand | Always consumes from source, publishes to destination |
| **Topology awareness** | Understands bindings (skips unroutable messages) | No awareness — moves everything |
| **Use case** | Multi-site messaging with automatic topology | Ad-hoc transfers, migrations, draining queues |

<img src="../pics/shovel.png" alt="segment" width="750">

Use **federation** when you need distributed pub/sub or demand-driven workload balancing across sites. Use **Shovel** when you need explicit, fine-grained control — such as one-off migrations, queue draining, or moving messages between different messaging systems (Shovel supports both AMQP 0-9-1 and AMQP 1.0 endpoints).

## Considerations

- **WAN-friendly** — Federation links use standard AMQP connections with internal acknowledgments and publisher confirms. They tolerate intermittent connectivity — reconnection and recovery are handled automatically (as described in [How It Works](#how-it-works)).

- **Ordering** — Federation does not guarantee global message ordering across clusters. Messages from multiple upstreams may interleave, and messages that take different federation paths may arrive out of order. Within a single link, order is preserved as long as there are no redeliveries.

- **Loop prevention** — Exchange federation uses the `max-hops` parameter (default: 1) to limit how far a message can travel across federation links. This prevents infinite loops when two brokers federate to each other in both directions. Additionally, a message will never visit the same node twice — RabbitMQ tracks the route in an `x-received-from` header. Queue federation does not need `max-hops` because its demand-driven design naturally prevents loops — messages only move toward consumers with unmet demand.

- **Security** — Federation links support TLS. Use `amqps://` URIs to encrypt traffic between sites. Upstream credentials are stored in the RabbitMQ parameter database.

- **Performance** — Each federation link is an AMQP connection with its own channel. High-throughput scenarios may benefit from increasing the `prefetch-count` upstream parameter (default is 1000).

- **Delivery guarantees** — Federation defaults to `ack-mode: on-confirm`, meaning the upstream delivery is acknowledged only after the downstream broker confirms publication. This provides at-least-once delivery, but duplicates are possible during failures.

- **No conflict with clustering** — Federation and clustering are not mutually exclusive. A common architecture is to run a cluster at each site and use federation to connect the sites together.

---

[← Previous: Streams](21-streams.md)
