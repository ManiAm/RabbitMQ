# Manual Cluster Formation

Manual cluster formation uses `rabbitmqctl` commands to join individual nodes into a cluster. This approach is suitable for local development, testing, and specific recovery scenarios. For production deployments, automated [peer discovery](19-peer-discovery.md) is strongly recommended.

## Prerequisites

Before forming a cluster, ensure that:

- All nodes are running **compatible versions** of RabbitMQ and Erlang/OTP. Using identical versions across all nodes is recommended.
- All nodes have compatible enabled **feature flags**.
- All nodes share the same [Erlang cookie](17-cluster.md#erlang-cookie).
- Each node has a unique [node name](17-cluster.md#node-names) and its hostname is resolvable by all other nodes.
- All nodes can communicate over the required [inter-node ports](17-cluster.md#cluster-networking), including TCP 4369 and 25672 by default.

## Commands

| Command | Purpose |
|---|---|
| `rabbitmqctl stop_app` | Stop the RabbitMQ application while keeping the Erlang VM running |
| `rabbitmqctl reset` | Return the node to a blank state by deleting its local data and removing its cluster membership |
| `rabbitmqctl join_cluster rabbit@<hostname>` | Join the cluster that the specified node belongs to |
| `rabbitmqctl start_app` | Start the RabbitMQ application |
| `rabbitmqctl cluster_status` | Display cluster membership and the status of its nodes |

On **RabbitMQ 4.0 and earlier**, the full sequence to join a node is:

```sh
rabbitmqctl stop_app
rabbitmqctl reset
rabbitmqctl join_cluster rabbit@<hostname>
rabbitmqctl start_app
```

On **RabbitMQ 4.1 and later**, `join_cluster` handles the stop, reset and restart automatically:

```sh
rabbitmqctl join_cluster rabbit@<hostname>
```

<img src="../pics/manual-cluster.png" alt="Messaging patterns overview" width="700">

> **Warning:** Joining a cluster discards the joining node's existing data, including messages and definitions. This operation is not reversible.

## Example

This example forms a three-node cluster using Docker Compose. Since the image is RabbitMQ 4.4.2, the example uses the simplified single-command join available in 4.1+.

### Step 1 — Start three standalone nodes

The following `docker-compose.yml` runs three RabbitMQ containers on the same bridge network. All three share the same Erlang cookie so they can authenticate with each other.

```yaml
services:
  rabbitmq1:
    image: rabbitmq:4.4.2-management
    container_name: rabbitmq1
    hostname: rabbitmq1
    networks:
      - rabbitmq-cluster
    ports:
      - "8082:15672"
    environment:
      RABBITMQ_ERLANG_COOKIE: "secretcookie"

  rabbitmq2:
    image: rabbitmq:4.4.2-management
    container_name: rabbitmq2
    hostname: rabbitmq2
    networks:
      - rabbitmq-cluster
    ports:
      - "8083:15672"
    environment:
      RABBITMQ_ERLANG_COOKIE: "secretcookie"

  rabbitmq3:
    image: rabbitmq:4.4.2-management
    container_name: rabbitmq3
    hostname: rabbitmq3
    networks:
      - rabbitmq-cluster
    ports:
      - "8084:15672"
    environment:
      RABBITMQ_ERLANG_COOKIE: "secretcookie"

networks:
  rabbitmq-cluster:
    driver: bridge
```

Start the containers and wait for all nodes to finish initializing:

```sh
docker compose up -d

docker exec rabbitmq1 rabbitmqctl await_startup
docker exec rabbitmq2 rabbitmqctl await_startup
docker exec rabbitmq3 rabbitmqctl await_startup
```

At this point, each node is running independently — no cluster has been formed yet. You can access each node's management UI:

- http://localhost:8082 — rabbitmq1
- http://localhost:8083 — rabbitmq2
- http://localhost:8084 — rabbitmq3

### Step 2 — Join nodes to the cluster

Join `rabbitmq2` to `rabbitmq1`:

```sh
docker exec -it rabbitmq2 rabbitmqctl join_cluster rabbit@rabbitmq1
```

Join `rabbitmq3` to `rabbitmq1`:

```sh
docker exec -it rabbitmq3 rabbitmqctl join_cluster rabbit@rabbitmq1
```

The target node identifies which cluster to join — you could also join `rabbitmq3` through `rabbitmq2` and the result would be the same.

> **Note:** The target node (`rabbit@rabbitmq1`) has no permanent master role. All nodes are peers at the cluster membership level, although individual queues, streams, and replicated metadata may have their own leaders and followers.

<img src="../pics/manual-cluster-example.png" alt="segment" width="650">

### Step 3 — Verify the cluster

```sh
docker exec -it rabbitmq1 rabbitmqctl cluster_status
```

The output should list all three nodes under **Running Nodes**. The management UI on any node also shows all three members:

<img src="../pics/cluster.png" alt="RabbitMQ management UI showing three cluster nodes" width="1000">

Once clustered, you can view and manage cluster-wide resources through the management UI on any node. CLI commands can also be executed against any accessible cluster member, although some operations (like `stop_app` or `reset`) are specific to the targeted node. Use `-n` to target a remote node:

```sh
docker exec -it rabbitmq1 rabbitmqctl -n rabbit@rabbitmq2 status
```

### Step 4 — Test cross-node routing

In a cluster, every node knows about every exchange, binding, and queue definition — but a classic queue's **messages** only live on the node where it was created. This step shows that you can still publish from a different node and the message reaches the right place.

<img src="../pics/cluster-example.png" alt="segment" width="800">

Create an exchange, a queue, and a binding on `rabbitmq1`. The queue's messages will be stored on `rabbitmq1`:

```sh
docker exec rabbitmq1 rabbitmqadmin declare exchange --name my_exchange --type direct
docker exec rabbitmq1 rabbitmqadmin declare queue --name my_queue
docker exec rabbitmq1 rabbitmqadmin declare binding \
    --source my_exchange --destination-type queue \
    --destination my_queue --routing-key my_key
```

Now publish a message through `rabbitmq2`. This node does not store `my_queue`'s messages, but it knows the exchange and binding exist:

```sh
docker exec rabbitmq2 rabbitmqadmin publish message \
    --exchange my_exchange --routing-key my_key \
    --payload "Hello from rabbitmq2"
```

Retrieve the message back on `rabbitmq1`, where the queue lives:

```sh
docker exec rabbitmq1 rabbitmqadmin get messages --queue my_queue
```

The message arrives because `rabbitmq2` routed it internally to `rabbitmq1`. The exchange and binding definitions are shared cluster-wide, so any node can accept a publish and forward it to the node that hosts the target queue.

---

[← Previous: RabbitMQ Cluster](17-cluster.md) | [Next: Peer Discovery →](19-peer-discovery.md)
