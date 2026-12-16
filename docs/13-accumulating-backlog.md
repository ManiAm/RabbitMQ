# Accumulating Backlog

A backlog builds up when producers publish messages faster than consumers can process them. Assume we have one producer and one consumer, but the consumer is slower:

- **Producer:** Publishes one message every **5 seconds**.
- **Consumer:** Processes one message every **15 seconds**.

In 15 seconds the producer sends 3 messages but the consumer finishes only 1 — the remaining 2 messages stay in the queue. This growing pile of unprocessed messages is the **backlog**.

<img src="../pics/backlog.png" alt="Accumulating backlog: producer outpaces consumer" width="600">

Left unchecked, this leads to increasing memory or disk usage and can eventually trigger RabbitMQ **resource alarms**, which temporarily block publishing connections until sufficient resources become available. Consumers continue operating during this time.

## Solutions

There are several ways to address this:

| Solution | Approach | Benefit |
|---|---|---|
| [Optimize processing](#optimize-consumer-processing) | Make each message faster to process | Reduces per-message time, preventing backlog |
| [Add more consumers](#add-more-consumers-scaling-out) | Process messages in parallel | Distributes workload, increasing throughput |
| [Set message TTL](#set-message-ttl) | Discard messages that wait too long | Prevents outdated messages from overloading the queue |
| [Set queue length limits](#set-queue-length-limits) | Bound the number or size of queued messages | Controls queue resource consumption |

### Optimize Consumer Processing

Reduce the time each message takes to process — for example, by optimizing database queries, reducing I/O, or batching work. If the consumer in our example can process each message in **5 seconds or less**, it keeps up with the producer and no backlog forms.

> **Tip:** Sometimes the consumer is slow not because of its own code, but because it waits on something else — like a database or an external API. In that case, slowing down the producer can be more effective than trying to speed up the consumer.

### Add More Consumers (Scaling Out)

Multiple consumers can consume from the same queue. RabbitMQ distributes messages in a **round-robin** fashion, so each consumer handles a portion of the workload. This is known as the [competing consumers](14-competing-consumers.md) pattern.

Combined with manual acknowledgments and [prefetch limits](10-message-reliability.md#2-manual-acknowledgment) (`basic_qos`), RabbitMQ limits the number of unacknowledged messages each consumer can hold. This allows faster consumers to receive more work as they acknowledge messages, while preventing slower consumers from accumulating too many outstanding deliveries.

### Set Message TTL

Message TTL (Time-To-Live) defines how long a message can remain **waiting in a queue** before it is discarded. TTL can be set at the queue level (affecting all messages) or per message (via the `expiration` [property](08-message-properties.md)).

```python
import pika

connection_param = pika.ConnectionParameters('localhost', port=5672)
connection = pika.Connection(connection_param)
channel = connection.channel()

# Declare a queue with a 30-second TTL (30000 milliseconds)
channel.queue_declare(
    queue='ttl_queue',
    durable=True,
    arguments={'x-message-ttl': 30000}
)

print(" [✓] Queue 'ttl_queue' declared with 30s TTL")
connection.close()
```

If a message remains in the queue beyond its TTL, it expires. Expired messages are either discarded or, if a [dead letter exchange](11-message-recovery.md) is configured, routed there for later inspection or retry.

<img src="../pics/TTL.png" alt="segment" width="600">

TTL is useful in real-time scenarios where outdated messages lose relevance — for example, sensor readings or price quotes that are only valid for a short window.

> **Note:** If both queue-level `x-message-ttl` and per-message `expiration` are set, the **shorter** value applies. Message TTL (`x-message-ttl`) is different from queue TTL (`x-expires`), which controls how long an **unused queue** can exist before RabbitMQ deletes it automatically.

### Set Queue Length Limits

RabbitMQ can limit the number of messages (or total size) a queue holds. When the limit is reached, the queue's **overflow policy** determines what happens to new or existing messages.

```python
import pika

connection_param = pika.ConnectionParameters('localhost', port=5672)
connection = pika.Connection(connection_param)
channel = connection.channel()

# Declare a queue with a maximum length of 1000 messages
channel.queue_declare(
    queue='task_queue',
    durable=True,
    arguments={
        'x-max-length': 1000,
        'x-overflow': 'reject-publish'
    }
)

print(" [✓] Queue 'task_queue' declared with max length 1000")
connection.close()
```

| Argument | Description |
|---|---|
| `x-max-length` | Maximum number of ready messages in the queue |
| `x-max-length-bytes` | Maximum total size of ready message bodies |
| `x-overflow` | What happens when the limit is reached (see below) |

| Overflow policy | Behavior |
|---|---|
| `drop-head` (default) | Removes the oldest message to make room for the new one |
| `reject-publish` | Rejects the incoming message (with publisher confirms, the producer receives a nack) |
| `reject-publish-dlx` | Rejects and [dead-letters](11-message-recovery.md) the incoming message |

---

[← Previous: Client Properties](12-client-properties.md) | [Next: Competing Consumers →](14-competing-consumers.md)
