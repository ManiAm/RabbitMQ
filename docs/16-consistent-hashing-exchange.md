# Consistent Hashing Exchange

## The Problem

Imagine you have **10,000 customers** and **4 queues**, and you want all orders from the same customer to always reach the same queue — so each queue processes a subset of customers in order.

With a [direct exchange](04-direct-exchange.md), you would need to create **10,000 bindings** — one per customer ID — and manually decide which customers go to which queue. If you later add a 5th queue, you would need to update thousands of bindings to rebalance.

**Consistent hashing** solves this. You create just **4 bindings** (one per queue), and the exchange automatically distributes customer IDs across them. The publisher sends messages with the customer ID as the routing key, and the exchange always routes messages from the same customer to the same queue — as long as the set of queues stays the same. No one manages per-customer mappings.

## What Is Consistent Hashing?

Consistent hashing is a technique for distributing items (in our case, routing keys) across a set of buckets (queues) so that:

1. **Each bucket gets a roughly equal share** of items.
2. **Changing the bucket set reassigns as few items as possible**, rather than reshuffling everything.

The second property is what makes consistent hashing "consistent" — most keys stay where they are when buckets are added. The exact redistribution behavior when buckets are *removed* depends on the algorithm, as explained below.

### Ring-Based Approach

The traditional approach uses a circular **hash ring**. First, each queue is placed on the ring by hashing its name — `hash("queue_a")`, `hash("queue_b")`, etc. Adding or removing a queue introduces or removes its positions without changing the positions of other queues. Every time a message arrives, the exchange hashes its routing key onto the same ring and walks **clockwise** until it hits the first queue. That queue receives the message.

<img src="../pics/ring-based.png" alt="segment" width="650">

The ring supports arbitrary queue removal — only keys near the removed queue's positions move to a different queue. However, it requires storing and searching all positions in memory.

Each queue can also be placed at **multiple** positions on the ring using **virtual nodes**. A queue with 3 virtual nodes appears at 3 positions, so it covers approximately 3× as much of the hash space as a queue with 1 virtual node. More virtual nodes also improve distribution evenness.

### Jump Consistent Hash

RabbitMQ uses a different algorithm called **Jump Consistent Hash** (Lamping & Veach, 2014). Instead of maintaining a ring of positions, it computes the target bucket directly using a mathematical function.

<img src="../pics/jump-consistent-hashing.png" alt="segment" width="650">

Jump Consistent Hash offers several advantages over traditional ring-based consistent hashing:

- **Uniform distribution** — distributes hash keys evenly across logical buckets without requiring numerous virtual nodes.
- **Low computational overhead** — determines the target bucket directly using a mathematical algorithm.
- **Low algorithm memory usage** — does not require storing a circular collection of sorted hash positions.
- **Minimal redistribution during bucket addition** — most keys retain their existing bucket assignments.

The main limitation of Jump Consistent Hash is that buckets must be numbered sequentially (`0, 1, 2, ...`). RabbitMQ handles this internally by maintaining a bucket-to-queue mapping. When a queue is added, new buckets are appended. When a queue is removed, its buckets are deleted and the remaining bucket IDs may be renumbered — which means some routing keys previously mapped to surviving queues can also move. The publisher never sees bucket numbers.

<img src="../pics/jump-consistent-hash-removal.png" alt="segment" width="650">

The Jump equivalent of virtual nodes is the **weight**. When you bind a queue, you specify a weight as the binding key. The weight determines how many logical buckets that queue receives. A queue with weight `"2"` gets twice as many buckets — and is expected to receive approximately twice as many distinct routing keys — as a queue with weight `"1"`. Weights are covered in detail in a [later section](#weights).

### Summary

|                   | Ring-based                         | Jump Consistent Hash |
|-------------------|------------------------------------|----------------------|
| Algorithm memory  | O(V) where V = virtual nodes       | O(1) — no stored positions |
| Distribution      | Depends on number of virtual nodes | Near-perfect with any bucket count |
| Bucket addition   | Minimal redistribution             | Minimal redistribution |
| Arbitrary removal | Supported directly                 | Not supported directly |

> The memory comparison refers to the underlying hashing algorithms. RabbitMQ's implementation also stores a bucket-to-queue mapping, whose size grows with the total number of assigned buckets.

## Enabling the Plugin

The consistent hashing exchange is provided by the `rabbitmq_consistent_hash_exchange` plugin, which ships with RabbitMQ but must be enabled:

```sh
rabbitmq-plugins enable rabbitmq_consistent_hash_exchange
```

The exchange type is `"x-consistent-hash"`.

## Example

This example creates a consistent hashing exchange with four queues. The producer publishes 40 messages across 10 different customer IDs. Each customer ID is used as the routing key, so the exchange hashes it and always routes that customer to the same queue — demonstrating sticky routing without per-customer bindings.

**setup.py** — Create the topology:

```python
import pika

connection_param = pika.ConnectionParameters('localhost', port=5672)
connection = pika.Connection(connection_param)
channel = connection.channel()

# Declare a consistent hashing exchange
channel.exchange_declare(
    exchange='ch_exchange',
    exchange_type='x-consistent-hash'
)

# Bind four queues with equal weight
for name in ['queue_a', 'queue_b', 'queue_c', 'queue_d']:
    channel.queue_declare(queue=name, durable=True)
    channel.queue_bind(
        queue=name,
        exchange='ch_exchange',
        routing_key='1'  # weight (number as a string)
    )

print(" [✓] Consistent hashing topology created")
connection.close()
```

**producer.py** — Publish messages with repeated routing keys to demonstrate sticky routing:

```python
import pika

connection_param = pika.ConnectionParameters('localhost', port=5672)
connection = pika.Connection(connection_param)
channel = connection.channel()

# 40 messages across 10 customers — each customer appears 4 times
for i in range(40):
    routing_key = f'customer-{i % 10}'
    channel.basic_publish(
        exchange='ch_exchange',
        routing_key=routing_key,
        body=f'Order {i} for {routing_key}'
    )
    print(f" [x] Sent: {routing_key}")

connection.close()
```

**consumer.py** — Consume from one of the queues:

```python
import threading
import pika

connection_param = pika.ConnectionParameters('localhost', port=5672)
connection = pika.Connection(connection_param)
channel = connection.channel()

def on_message(ch, method, properties, body):
    print(f" [x] {body.decode()}")
    ch.basic_ack(delivery_tag=method.delivery_tag)

channel.basic_consume(queue='queue_a', on_message_callback=on_message)

print(' [*] Waiting for messages on queue_a...')

try:
    threading.Event().wait()
except KeyboardInterrupt:
    print('Stopping consumer...')
finally:
    connection.close()
```

After running the producer, the exchange hashes each customer ID and routes it to the same queue each time. For example, all four messages for `customer-3` go to `queue_b`, and all four messages for `customer-1` go to `queue_d` — the customer never "jumps" between queues. This is the sticky routing behavior.

In this run, the distribution was not perfectly even — `queue_a` and `queue_b` each got 2 customers (8 messages), while `queue_c` and `queue_d` each got 3 customers (12 messages). This is normal. The exchange distributes *routing keys* across queues, so the message count per queue depends on how many customers happen to hash to it. A different deployment may produce a different customer-to-queue mapping.

<img src="../pics/msg-distribution.png" alt="segment" width="650">

> **Note:** Routing key distribution and message distribution are not necessarily the same. For example, if two queues each receive one customer but one customer sends 90% of all messages, the queues have equal key distribution (50/50) but very unequal message load (90/10). Consistent hashing distributes *keys*, not individual messages.

## Weights

In the example above, each queue is bound with a weight of `"1"`. To create an unequal distribution, bind queues with different weights. The following assumes a **fresh topology** (no existing bindings on the exchange):

```python
# queue_a and queue_b: weight 1 (1 bucket each)
channel.queue_bind(queue='queue_a', exchange='ch_exchange', routing_key='1')
channel.queue_bind(queue='queue_b', exchange='ch_exchange', routing_key='1')

# queue_c: weight 2 (2 buckets — receives ~2× as many keys)
channel.queue_bind(queue='queue_c', exchange='ch_exchange', routing_key='2')

# queue_d: weight 4 (4 buckets — receives ~4× as many keys)
channel.queue_bind(queue='queue_d', exchange='ch_exchange', routing_key='4')
```

| Queue | Weight | Buckets | Expected share |
|---|---|---|---|
| `queue_a` | `"1"` | 1 | ~12.5% |
| `queue_b` | `"1"` | 1 | ~12.5% |
| `queue_c` | `"2"` | 2 | ~25% |
| `queue_d` | `"4"` | 4 | ~50% |
| **Total** | | **8** | **100%** |

For most use cases, equal weights of `"1"` are recommended.

> **Important:** Each queue should have only **one binding** to the exchange. If multiple bindings are created for the same queue, only the first one takes effect.

> **Note:** The mapping between routing keys and queues may change when queues are added or removed, binding weights change, or the broker restarts.

## Hashing by Header or Property

By default, the exchange hashes the **routing key**. If the routing key is needed for other purposes (e.g., in an [E2E binding](15-exchange-to-exchange-binding.md) chain), you can hash a message header or property instead:

| Exchange argument | Hashes on | Example value |
|---|---|---|
| *(default)* | Routing key | — |
| `hash-header` | A named message header | `'session-id'` |
| `hash-property` | A standard AMQP property | `'message_id'`, `'correlation_id'`, or `'timestamp'` |

These options are **mutually exclusive** — set only one per exchange.

```python
# Hash on a custom header instead of the routing key
channel.exchange_declare(
    exchange='ch_header_exchange',
    exchange_type='x-consistent-hash',
    arguments={'hash-header': 'session-id'}
)

# Bind queues (same as before)
for name in ['queue_a', 'queue_b', 'queue_c', 'queue_d']:
    channel.queue_declare(queue=name, durable=True)
    channel.queue_bind(
        queue=name,
        exchange='ch_header_exchange',
        routing_key='1'
    )
```

When publishing, include the header. RabbitMQ hashes the header value (`session-123`), not the routing key:

```python
channel.basic_publish(
    exchange='ch_header_exchange',
    routing_key='order.created',
    body='New order',
    properties=pika.BasicProperties(
        headers={'session-id': 'session-123'}
    )
)
```

> **Note:** If messages do not contain the specified header or property, they are all routed to the **same** arbitrarily selected queue (not a random queue per message). This can cause uneven distribution.

## Message Ordering

Sticky routing alone does not guarantee strict message ordering. To help preserve per-customer processing order:

- Keep the hash-to-queue mapping **stable** — avoid adding or removing queues during active message flow. When a queue is added, some customers are reassigned to the new queue, and their in-flight messages may now be split across two queues.
- Use **one active consumer per queue** and process messages sequentially.
- Account for **message redeliveries** — if a message is requeued after a failed acknowledgment, it may be delivered out of its original order.
- Avoid **message priorities**, which can change delivery order within a queue.

For applications that require strict per-customer ordering with a fixed number of queues, RabbitMQ also provides the built-in **modulus hash exchange** (`x-modulus-hash`), which distributes messages using a simple modulo operation and avoids the redistribution complexity of consistent hashing.

## When to Use It

The consistent hashing exchange is useful when:

- Messages should be **grouped by key** — for example, all orders from the same customer go to the same queue. Combined with a single consumer per queue, this helps preserve per-customer ordering.
- The number of queues may **change over time** — adding a queue redistributes only a small fraction of keys. Removing a queue may cause additional redistribution due to bucket renumbering.
- **Weighted distribution** is needed — different queues can receive different proportions of routing keys based on their binding weights.
- You need **even distribution without publisher knowledge** — the publisher does not need to know how many queues exist or how they are bound.

For simple round-robin distribution (where message grouping doesn't matter), [competing consumers](14-competing-consumers.md) on a single queue is a simpler approach.

---

[← Previous: Exchange-to-Exchange (E2E) Binding](15-exchange-to-exchange-binding.md) | [Next: RabbitMQ Cluster →](17-cluster.md)
