# Quorum Queues

On a single RabbitMQ node, a classic queue stores its messages on that node, and consumers read from it. When you move to a [RabbitMQ cluster](17-cluster.md#what-clustering-replicates), you have multiple nodes, but each classic queue still stores its messages on only one of them. If that node goes down, the queue and its messages become unavailable — even though the rest of the cluster is still running.

A **quorum queue** addresses this limitation by replicating its messages across multiple nodes in the cluster. If a node fails, the queue can continue operating as long as a majority of its replicas remain available. In short, it is a durable, replicated queue designed to provide high availability and data safety.

## How It Works

Quorum queues are built on the [Raft consensus algorithm](https://raft.github.io/). Raft manages the entire lifecycle — electing a leader, replicating messages, confirming writes, and recovering from failures:

1. When a quorum queue is declared, RabbitMQ creates a group of **replicas** across cluster nodes. Raft elects one as the **leader**; the rest become **followers**.

2. **All reads and writes go through the leader.** When a producer publishes a message, it goes to the leader. When a consumer reads a message, it also reads from the leader. Clients can connect to any node in the cluster — RabbitMQ internally routes the operation to the leader behind the scenes.

3. For writes, the leader replicates each message to the followers. A message is confirmed to the producer only after a **majority (quorum)** of replicas have durably stored it. This is what makes quorum queues safe — confirmed messages survive node failures.

4. If the leader fails, Raft automatically elects a new leader from the remaining replicas, and the queue resumes after a brief election period. Both publishing and consuming continue through the new leader.

The diagram below shows a 3-node cluster with one leader (Node 1) and two followers (Node 2, Node 3).

<img src="../pics/quorum-queue.png" alt="segment" width="650">

A message flows through three phases:

**Phase 1 — Publishing**

- **Step 1:** The producer sends a message to the leader (Node 1). This is the only node that accepts writes — even if the producer connects to a different node, RabbitMQ forwards the message to the leader internally.

**Phase 2 — Replication & Confirmation**

- **Step 2:** The leader copies (replicates) the message to both followers (Node 2 and Node 3).
- **Step 3:** Each follower stores the message and sends an acknowledgment (Ack) back to the leader, saying "I got it."
- **Step 4:** The leader only needs **one** follower to acknowledge before it has a **quorum** (2 out of 3 — a majority). Once quorum is reached, the leader confirms the message back to the producer. The producer now knows the message is safely stored on multiple nodes.

**Phase 3 — Consumption**

- **Step 5:** The leader delivers the message to the consumer.
- **Step 6:** The consumer processes the message and sends an acknowledgment (Ack) back to the leader. Only then does RabbitMQ consider the message fully handled and remove it from the queue.

> **Important:** Quorum queues support both `auto_ack=True` and manual acknowledgment, but **manual acknowledgment is strongly recommended**. With `auto_ack=True`, RabbitMQ considers a message handled the moment it sends it to the consumer — if the consumer crashes during processing, that message is lost. With [manual acknowledgment](10-message-reliability.md#2-manual-acknowledgment), RabbitMQ requeues unacknowledged messages for redelivery if the consumer's channel or connection closes. This provides **at-least-once delivery**, but applications should be prepared to handle duplicate deliveries.

### What Is a Quorum?

A quorum means **"more than half."** Before RabbitMQ confirms a message, the majority of replicas must have stored it. This way, even if some nodes go down, the surviving majority still has the data.

The formula is: **quorum = ⌊N/2⌋ + 1** (where N is the number of replicas). In plain terms — divide the number of replicas by 2, round down, and add 1.

| Replicas (N) | Quorum (⌊N/2⌋ + 1)   | Can tolerate failures (N − Quorum) |
|--------------|---------------------|------------------------------------|
| 3            | 2                   | 1 node                             |
| 5            | 3                   | 2 nodes                            |
| 7            | 4                   | 3 nodes                            |

For example, with 3 replicas the quorum is 2. That means 2 out of 3 nodes must confirm the message. If 1 node crashes, the remaining 2 still form a majority — so the queue keeps working. But if 2 nodes crash, only 1 is left, which is not a majority, and the queue becomes unavailable until a node comes back.

A 3-node setup is the most common choice for production.

> **Why odd numbers?** An even number of replicas does not improve fault tolerance. For example, 4 replicas need a quorum of 3, so they can only tolerate 1 failure — the same as 3 replicas. You add an extra node but gain nothing. That is why odd numbers (3, 5, 7) are recommended.

The number of replicas does not have to match the cluster size. The default initial group size is **3**, but it is limited by the number of available nodes — a 1-node cluster gets 1 replica, a 2-node cluster gets 2, and a 3+ node cluster gets 3. Adding new nodes to the cluster does not automatically add replicas to existing queues. The initial group size can be configured with `x-quorum-initial-group-size`:

```python
channel.queue_declare(
    queue='orders',
    durable=True,
    arguments={
        'x-queue-type': 'quorum',
        'x-quorum-initial-group-size': 3
    }
)
```

For example, in a 5-node cluster with a 3-replica quorum queue, the queue can tolerate 1 replica failure — not 2.

<img src="../pics/quorum-example.png" alt="segment" width="600">

## Quorum Queues vs. Classic Queues

| Feature | Classic Queue | Quorum Queue |
|---|---|---|
| **Replication** | Single node | Multiple nodes |
| **Data safety** | No protection against permanent loss of the hosting node | Protects confirmed messages within quorum limits |
| **Leader election** | Not applicable | Automatic |
| **Performance** | No replication overhead | Additional replication and consensus overhead |
| **Queue durability** | Optional (`durable=True`) | Always durable (enforced) |
| **Message persistence** | Configured per message | Always persistent |
| **Message TTL** | Supported | Supported (since RabbitMQ 3.10) |
| **Message priority** | Supported via `x-max-priority` | Supported (since RabbitMQ 4.0) |
| **Exclusive / auto-delete** | Supported | Not supported |
| **Automatic acknowledgment** | Supported | Supported (but manual ack is recommended) |
| **Poison message handling** | No built-in delivery limit | Built-in delivery limit |
| **Dead-lettering** | At-most-once | At-most-once by default; configurable at-least-once |

> **When to use which:** Use classic queues for workloads that do not require replicated message storage. Use quorum queues for anything that must survive node failures — order processing, payment events, audit logs, etc.

## Example

The following example declares and uses a quorum queue. The example is split into three scripts:

1. **Setup** — Declares the quorum queue.
2. **Producer** — Publishes messages with publisher confirms.
3. **Consumer** — Consumes messages with manual acknowledgment.

### Setup

```python
# setup.py

import pika

connection_param = pika.ConnectionParameters('localhost', port=5672)
connection = pika.Connection(connection_param)
channel = connection.channel()

# Declare a quorum queue
queue_name = 'orders'
channel.queue_declare(
    queue=queue_name,
    durable=True,
    arguments={'x-queue-type': 'quorum'}
)

print(f" [✓] Quorum queue '{queue_name}' declared")
connection.close()
```

Run the setup:

    $ python3 setup.py
    [✓] Quorum queue 'orders' declared

After running the setup, you can verify the queue in the RabbitMQ management UI (see [Installing RabbitMQ](03-rabbitmq-install.md#rabbitmq-management-plugin)). The queue type column shows **quorum** instead of **classic**.

#### Setup Walkthrough

- **Declare the quorum queue** — Uses `queue_declare` with `x-queue-type: quorum` in the `arguments` to create a quorum queue instead of a classic queue. `durable=True` is required — quorum queues are always durable by design, and RabbitMQ rejects the declaration if `durable` is not set to `True`.

- **Default replica count** — RabbitMQ creates up to 3 replicas depending on cluster size. On a standalone node, the queue works but provides no high availability.

- **No exchange needed** — This example publishes directly to the queue using the [default exchange](09-default-exchange.md), so no exchange declaration or binding is needed.

### Producer

```python
# producer.py

import threading
import pika

connection_param = pika.ConnectionParameters('localhost', port=5672)
connection = pika.Connection(connection_param)
channel = connection.channel()

# Track confirmation result
confirmed = threading.Event()
confirm_result = {'acked': False}


def on_confirm(frame):
    confirm_result['acked'] = isinstance(frame.method, pika.spec.Basic.Ack)
    confirmed.set()


# Enable publisher confirms
channel.confirm_delivery(on_confirm)

# Publish messages to the quorum queue via the default exchange
queue_name = 'orders'
for i in range(1, 4):
    message = f'Order {i}'

    confirmed.clear()
    confirm_result['acked'] = False

    channel.basic_publish(
        exchange='',
        routing_key=queue_name,
        body=message,
        mandatory=True
    )
    confirmed.wait(timeout=5)

    if confirm_result['acked']:
        print(f" [x] Confirmed: {message}")
    else:
        print(f" [!] Not confirmed: {message}")

connection.close()
```

Run the producer:

    $ python3 producer.py
    [x] Confirmed: Order 1
    [x] Confirmed: Order 2
    [x] Confirmed: Order 3

#### Producer Walkthrough

- **Publisher confirms** — `confirm_delivery(on_confirm)` enables publisher confirmations and registers a callback that fires for each `Basic.Ack` or `Basic.Nack` from the broker. The producer waits for the confirmation before reporting success. For a message routed to a quorum queue, a `Basic.Ack` means the message has been durably replicated to a majority of replicas. A `Basic.Nack` means the broker could not commit the message. Without confirms, the producer has no way to know if a message was successfully committed.

- **Mandatory publishing** — `mandatory=True` causes the broker to return the message if it cannot be routed to a queue, rather than silently dropping it.

- **Publish via the default exchange** — Messages are published with `exchange=''` and `routing_key='orders'`, routing them through the [default exchange](09-default-exchange.md). From the producer's perspective, publishing to a quorum queue is identical to publishing to a classic queue — the queue type is transparent.

### Consumer

```python
# consumer.py

import threading
import pika

connection_param = pika.ConnectionParameters('localhost', port=5672)
connection = pika.Connection(connection_param)
channel = connection.channel()

# Set QoS to control message prefetching
channel.basic_qos(prefetch_count=10)

# Define the callback function for incoming messages
def callback(ch, method, properties, body):
    print(f" [x] Processing: {body.decode()}")
    ch.basic_ack(delivery_tag=method.delivery_tag)

# Start consuming messages from the queue
channel.basic_consume(queue='orders', on_message_callback=callback)

print(' [*] Waiting for orders. To exit press CTRL+C')
try:
    threading.Event().wait()
except KeyboardInterrupt:
    connection.close()
```

Run the consumer:

    $ python3 consumer.py
    [*] Waiting for orders. To exit press CTRL+C
    [x] Processing: Order 1
    [x] Processing: Order 2
    [x] Processing: Order 3

#### Consumer Walkthrough

- **Set QoS** — `basic_qos(prefetch_count=10)` limits how many unacknowledged messages the broker sends to this consumer at a time. This is recommended for quorum queues to prevent a single consumer from being overwhelmed.

- **Manual acknowledgment** — `auto_ack` is not passed to `basic_consume`, so it defaults to `False`. The consumer explicitly acknowledges each message with `ch.basic_ack(...)` after processing it. If the consumer's connection closes before acknowledging, the broker requeues the message for redelivery to an available consumer. This provides **at-least-once delivery** — applications should handle potential duplicates. This is the recommended pattern for quorum queues (see [Consumer Acknowledgments](10-message-reliability.md#consumer-acknowledgments)).

## Poison Message Handling

A poison message is a message that repeatedly fails processing — every time a consumer receives it, something goes wrong (a bug, bad data, etc.), and the message is returned to the queue. It then gets delivered again, fails again, gets returned again, and so on forever.

**With classic queues**, there is no built-in protection against this. If a consumer calls `basic_nack` with `requeue=True`, the message goes back to the queue indefinitely. It is up to your application to detect the loop and stop it — for example by using `requeue=False` after a few attempts, which either discards the message or sends it to a [dead-letter exchange](11-message-recovery.md) if one is configured (see [Negative Acknowledgments](10-message-reliability.md#3-negative-acknowledgments)).

**With quorum queues**, RabbitMQ handles this for you. Each quorum queue has a built-in **delivery limit** — the maximum number of times a message can be delivered before RabbitMQ automatically removes it from the queue. Starting with RabbitMQ 4.0, the default delivery limit is **20**. You can customize it when declaring the queue:

```python
channel.queue_declare(
    queue='orders',
    durable=True,
    arguments={
        'x-queue-type': 'quorum',
        'x-delivery-limit': 5
    }
)
```

Or apply it as a policy to an existing queue without redeclaring it:

```sh
rabbitmqctl set_policy orders-delivery-limit \
    '^orders$' \
    '{"delivery-limit":5}' \
    --apply-to quorum_queues
```

When a message exceeds its delivery limit, the quorum queue automatically [dead-letters](11-message-recovery.md) it (if a dead-letter exchange is configured) or drops it.

> **`basic.reject` vs `basic.nack` (RabbitMQ 4.3+):** Starting with RabbitMQ 4.3, only `basic.reject(requeue=True)` increments the `x-delivery-count` header and counts toward the delivery limit. `basic.nack(requeue=True)` does **not** — it increments `x-acquired-count` instead, which is not checked against the limit. This means repeatedly nacking a message will **never** trigger the delivery limit, and the message can be redelivered indefinitely. If your consumer needs poison message protection, use `basic.reject` instead of `basic.nack` for failed deliveries.
>
> | Operation | Increments `x-delivery-count`? | Counts toward limit? |
> |---|---|---|
> | `basic.reject(requeue=True)` | Yes | Yes |
> | `basic.nack(requeue=True)` | No | No |
> | Consumer crash / connection loss | Yes | Yes |

<img src="../pics/poison-quorum.png" alt="segment" width="600">

> **Tip:** Always configure a dead-letter exchange for quorum queues to avoid unintentionally discarding messages that exceed the delivery limit.

## Demonstrating Leader Failover

This section uses the three-node cluster from [Manual Cluster Formation](18-manual-cluster-formation.md) to demonstrate that quorum queues survive a node failure.

**1. Publish fresh messages** (with the consumer stopped so the messages stay in the queue):

```sh
python3 producer.py
```

**2. Check which node is the queue leader:**

```sh
docker exec rabbitmq1 rabbitmq-queues quorum_status orders
```

Look for the `Leader` line in the output. It may be any node — for this example, assume it shows `rabbit@rabbitmq1`.

**3. Stop the leader node:**

```sh
docker stop rabbitmq1
```

**4. Verify a new leader was elected** by checking the quorum status from a surviving node:

```sh
docker exec rabbitmq2 rabbitmq-queues quorum_status orders
```

The output should show a different node as the new leader (e.g., `rabbit@rabbitmq2`).

**5. Verify the messages are still available:**

```sh
docker exec rabbitmq2 rabbitmqadmin get messages --queue orders --count 3 --ack-mode ack_requeue_true
```

The messages published in step 1 are still there — they were replicated before the leader went down.

**6. Restart the failed node:**

```sh
docker start rabbitmq1
```

The node rejoins the cluster and its replica catches up with the current leader. It does not automatically reclaim leadership.

<img src="../pics/leader-failover.png" alt="segment" width="600">

## Considerations

- **Always durable** — Quorum queues cannot be non-durable, exclusive, or auto-delete. They are designed for long-lived, shared queues.

- **Message priority** — Supported since RabbitMQ 4.0. Does not require the `x-max-priority` queue argument.

- **Replication overhead** — Each published message must be durably stored by a majority of replicas before being confirmed. This introduces additional network, disk I/O, and consensus overhead.

- **Cluster size** — Quorum queues can operate on a single node, but at least 3 replicas across 3 nodes are recommended. Two replicas provide data replication but cannot tolerate a failure while remaining operational.

- **Quorum availability** — If a majority of replicas becomes unavailable, the queue stops serving operations until quorum is restored. Quorum queues prioritize **consistency over availability**.

- **Replica configuration** — The initial replica count can be configured per queue using `x-quorum-initial-group-size`. Replication is configured per queue, not per exchange binding.

- **Publisher confirms and consumer acknowledgments** — Use both mechanisms to achieve reliable message delivery. Replication alone does not guarantee end-to-end delivery.

- **Client reconnection** — Leader failover is automatic, but if a client's connected node fails, the client must reconnect to a surviving node.

---

[← Previous: Peer Discovery](19-peer-discovery.md) | [Next: Streams →](21-streams.md)
