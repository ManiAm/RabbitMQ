# Peer Discovery

Peer discovery is the process by which RabbitMQ nodes automatically find each other and form a cluster. Instead of manually running `rabbitmqctl join_cluster` on each node (as in [manual cluster formation](18-manual-cluster-formation.md)), you configure a discovery backend in `rabbitmq.conf` and let nodes cluster themselves.

This is the recommended approach for production deployments, especially in dynamic environments where nodes may be added or replaced without manual intervention. However, peer discovery only handles cluster formation and joining — it does not automatically remove decommissioned nodes or redistribute queue replicas.

> **Note:** Peer discovery is performed when a node starts with an **uninitialized database**, such as during its first startup or after a reset. On subsequent restarts, an existing cluster member uses its persisted membership information to reconnect to its peers.

<img src="../pics/cluster-state.png" alt="segment" width="700">

## Prerequisites

Regardless of which backend is used:

- All nodes must share the same [Erlang cookie](17-cluster.md#erlang-cookie).
- Each node must have a unique [node name](17-cluster.md#node-names).
- Nodes must be able to resolve and reach each other over the required [inter-node ports](17-cluster.md#cluster-networking).
- Any required discovery **plugins must be enabled before initial startup**.

## Discovery Backends

RabbitMQ supports several peer discovery backends:

| Backend       | Config value     | Support  | Use case |
|---------------|------------------|----------|----------|
| Static config | `classic_config` | Built-in | Fixed clusters with known node names |
| DNS           | `dns`            | Built-in | DNS-based service discovery |
| Kubernetes    | `k8s`            | Plugin   | Kubernetes StatefulSets |
| etcd          | `etcd`           | Plugin   | Environments using etcd for coordination |
| AWS           | `aws`            | Plugin   | EC2 instances and Auto Scaling groups |
| Consul        | `consul`         | Plugin   | Environments using HashiCorp Consul |

Discovery plugins must be enabled before the node's first startup.

## Static Configuration

Static configuration lists the cluster nodes directly in `rabbitmq.conf`. Every node in the cluster uses the same list:

```ini
cluster_formation.peer_discovery_backend = classic_config
cluster_formation.classic_config.nodes.1 = rabbit@rabbitmq1
cluster_formation.classic_config.nodes.2 = rabbit@rabbitmq2
cluster_formation.classic_config.nodes.3 = rabbit@rabbitmq3
```

During initial startup, a node uses this list to discover its peers and form or join a cluster.

This is the simplest automated approach for clusters with predictable node names. The discovery list must be maintained as the deployment changes — updating the list does not automatically add or remove existing cluster members.

## DNS-Based Discovery

DNS-based discovery queries a DNS record to retrieve the list of peer nodes:

```ini
cluster_formation.peer_discovery_backend = dns
cluster_formation.dns.hostname = rabbitmq-cluster.example.com
```

A starting node resolves the configured hostname to IP addresses, performs **reverse DNS lookups** to get hostnames, and constructs node names by adding the `rabbit@` prefix.

<img src="../pics/dns-discovery.png" alt="segment" width="700">

This approach decouples the discovery list from individual configuration files. DNS records can be updated as nodes are provisioned or decommissioned, without modifying each node's config.

> **Note:** If you are using fully qualified domain names, set `RABBITMQ_USE_LONGNAME=true` on all nodes.

## Kubernetes-Based Discovery

The `rabbitmq_peer_discovery_k8s` plugin automates cluster formation in Kubernetes.

Starting with RabbitMQ 4.1, the plugin uses the **predictable naming convention of StatefulSet pods** rather than querying the Kubernetes API. The pod with the lowest ordinal index (typically `rabbitmq-0`) acts as the seed node and initializes the cluster. Other pods (e.g., `rabbitmq-1`, `rabbitmq-2`) join the seed node.

<img src="../pics/kuber.png" alt="segment" width="500">

Enable the plugin before the first startup:

```sh
rabbitmq-plugins --offline enable rabbitmq_peer_discovery_k8s
```

Configure the discovery backend:

```ini
cluster_formation.peer_discovery_backend = k8s
```

For most deployments, no additional peer discovery configuration is required. The StatefulSet and its headless Service provide stable network identities for the pods.

> **Tip:** For Kubernetes deployments, the [RabbitMQ Cluster Operator](https://www.rabbitmq.com/kubernetes/operator/operator-overview) is the recommended deployment mechanism. It automates cluster deployment, peer discovery configuration, scaling, and rolling updates.

## etcd-Based Discovery

The `rabbitmq_peer_discovery_etcd` plugin uses an etcd key-value store to register and discover cluster members. Each node registers its presence in etcd using a key associated with a lease and discovers other registered nodes. Running nodes periodically renew their leases to maintain their registrations.

Enable the plugin before the first startup:

```sh
rabbitmq-plugins --offline enable rabbitmq_peer_discovery_etcd
```

Configure the discovery backend:

```ini
cluster_formation.peer_discovery_backend = etcd
cluster_formation.etcd.endpoints.1 = etcd1.example.com:2379
cluster_formation.etcd.endpoints.2 = etcd2.example.com:2379
cluster_formation.etcd.key_prefix = rabbitmq
cluster_formation.etcd.cluster_name = default
```

> **Note:** The etcd plugin requires etcd 3.4 or later.

---

[← Previous: Manual Cluster Formation](18-manual-cluster-formation.md) | [Next: Quorum Queues →](20-quorum-queues.md)
