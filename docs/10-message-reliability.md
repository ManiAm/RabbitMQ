# Message Reliability

Message reliability in RabbitMQ refers to the mechanisms used to reduce message loss, detect delivery failures, and recover from broker restarts, consumer failures, or routing failures.

> **Note:** This chapter covers reliability for **classic queues**. [Quorum queues](20-quorum-queues.md) and [streams](21-streams.md) have different durability and replication behavior — see their respective chapters for details.

RabbitMQ provides several techniques, each addressing a different failure scenario:

| Technique | Purpose |
|---|---|
| [Durable Queues](#durable-queues) | Preserve queue definitions across broker restarts |
| [Persistent Messages](#persistent-messages) | Preserve messages across broker restarts |
| [Consumer Acknowledgments](#consumer-acknowledgments) | Recover unacknowledged messages after consumer failures |
| [Publisher Confirms](#publisher-confirms) | Allow publishers to verify the broker successfully handled their messages |
| [Mandatory Publishing](#mandatory-publishing) | Notify publishers when messages cannot be routed to any queue |

Each technique addresses one link in the message delivery chain. Publisher confirms and mandatory publishing **detect** failures — the application must take appropriate recovery actions (such as retrying). For full reliability, these techniques are typically used together.

> **Note:** These mechanisms reduce message loss but do not guarantee that every message is delivered exactly once. See [Delivery Guarantees](#delivery-guarantees) at the end of this chapter.

## Durable Queues

A durable queue survives broker restarts — its definition is persisted to disk. Without `durable=True`, the queue and all its messages are lost when the broker restarts.

```python
channel.queue_declare(queue='orders', durable=True)
```

A durable queue preserves the queue itself, not necessarily its messages. For messages to survive a restart, they must also be marked as [persistent](#persistent-messages). Bindings also require both the exchange and the queue to be durable — if either side is non-durable, the binding is lost on restart.

> Starting with RabbitMQ 4.3, non-durable, non-exclusive classic queues are disabled by default.

## Persistent Messages

A persistent message is marked for recovery after a broker restart. Persistence is set via the `delivery_mode` property:

```python
channel.basic_publish(
    exchange='',
    routing_key='orders',
    body='Order #1234',
    properties=pika.BasicProperties(delivery_mode=2)  # persistent
)
```

| `delivery_mode`  | Behavior |
|------------------|----------|
| `1` (transient)  | May be written to disk but is **not recovered** after a restart |
| `2` (persistent) | Written to disk and **recovered** after a restart (when in a durable queue) |

For classic queues, both conditions must be met for a message to survive a restart: the queue must be **durable** and the message must be **persistent**. Even then, a message can still be lost if the broker crashes before completing the disk write — [publisher confirms](#publisher-confirms) verify that persistence operations completed. See [Message Properties](08-message-properties.md) for the full list of properties.

<img src="../pics/rabbitmq_durability_and_persistence.png" alt="segment" width="800">

> **Note:** Persistent messages may introduce additional storage and synchronization overhead. Actual performance depends on the queue type, workload, and storage configuration.

## Consumer Acknowledgments

Consumer acknowledgments control when RabbitMQ removes a message from the queue.

<img src="../pics/rabbitmq_consumer_acknowledgments.png" alt="segment" width="900">

### 1. Automatic Acknowledgment

With `auto_ack=True`, RabbitMQ considers a message delivered as soon as it sends it to the consumer, without waiting for confirmation. If the consumer crashes before processing the message, that message is lost.

```python
channel.basic_consume(queue='orders', on_message_callback=callback, auto_ack=True)
```

This mode is used in the examples throughout docs [04](04-direct-exchange.md)–[09](09-default-exchange.md) for simplicity. It is suitable when message loss is acceptable.

### 2. Manual Acknowledgment

With `auto_ack=False` (the default), messages remain in an "unacknowledged" state until the consumer explicitly acknowledges them. If the consumer disconnects before acknowledging, RabbitMQ requeues the message and delivers it to an available consumer (which may be the same consumer or a different one).

```python
# consumer.py

import threading
import pika

# Step 1: Establish a connection to the RabbitMQ server
connection_param = pika.ConnectionParameters('localhost', port=5672)
connection = pika.Connection(connection_param)
channel = connection.channel()

# Step 2: Set prefetch to control how many unacknowledged messages are delivered
channel.basic_qos(prefetch_count=10)

# Step 3: Define the callback with manual acknowledgment
def callback(ch, method, properties, body):
    print(f" [x] Processing: {body.decode()}")
    # ... process the message ...
    ch.basic_ack(delivery_tag=method.delivery_tag)
    print(f" [✓] Acknowledged: {body.decode()}")

# Step 4: Start consuming (auto_ack defaults to False)
channel.basic_consume(queue='orders', on_message_callback=callback)

print(' [*] Waiting for messages. To exit press CTRL+C')

try:
    threading.Event().wait()
except KeyboardInterrupt:
    connection.close()
```

#### Walkthrough

- **Set prefetch** — `basic_qos(prefetch_count=10)` limits how many unacknowledged messages the broker sends to this consumer at a time. This prevents a single consumer from being overwhelmed and improves load balancing when multiple consumers share a queue (see [Competing Consumers](14-competing-consumers.md)). A lower prefetch redistributes work faster; a higher prefetch may improve throughput.

- **Acknowledge after processing** — `ch.basic_ack(delivery_tag=method.delivery_tag)` tells RabbitMQ the message was successfully processed and can be removed from the queue. The `delivery_tag` identifies the specific delivery and is scoped to its channel — it is not a globally unique message identifier.

- **No `auto_ack`** — When `auto_ack` is not passed, it defaults to `False`. Messages stay in the queue until explicitly acknowledged.

## Negative Acknowledgments

If processing fails, the consumer can reject the message instead of acknowledging it:

| Method | Action | Requeue? |
|---|---|---|
| `basic_ack` | Confirms successful processing | No — message is removed |
| `basic_nack` | Signals processing failure (one or many) | Yes if `requeue=True` |
| `basic_reject` | Rejects a single delivery | Yes if `requeue=True` |

`basic_ack` and `basic_nack` accept a `multiple=True` parameter that acknowledges or rejects all deliveries up to and including the specified `delivery_tag`. `basic_reject` always operates on a single delivery.

```python
# Reject and requeue for retry
ch.basic_nack(delivery_tag=method.delivery_tag, requeue=True)

# Reject without requeue (message is discarded or dead-lettered)
ch.basic_nack(delivery_tag=method.delivery_tag, requeue=False)
```

> **Warning:** Repeatedly requeuing a message that cannot be processed creates an infinite redelivery loop. Use `requeue=False` to stop retrying — the message is then either discarded or, if a [dead-letter exchange](11-message-recovery.md) is configured, routed there for later inspection.

## Publisher Confirms

By default, RabbitMQ does not notify the publisher whether a message was successfully handled. **Publisher confirms** add this feedback: once enabled on a channel, the broker acknowledges (`ack`) or negatively acknowledges (`nack`) each published message.

What a positive confirmation means depends on the message and destination:

| Scenario | Meaning of ACK |
|---|---|
| Transient message → queue | Destination queues accepted the message |
| Persistent message → durable queue | Required persistence operations completed |
| Unroutable message | Broker completed routing evaluation (no destination found) |

```python
# producer.py

import threading
import pika

# Step 1: Establish a connection to the RabbitMQ server
connection_param = pika.ConnectionParameters('localhost', port=5672)
connection = pika.Connection(connection_param)
channel = connection.channel()

# Step 2: Define a confirmation callback
confirmed = threading.Event()

def on_confirm(method_frame):
    tag = method_frame.method.delivery_tag
    if isinstance(method_frame.method, pika.spec.Basic.Ack):
        print(f" [✓] Message confirmed by broker (delivery_tag={tag})")
    else:
        print(f" [✗] Message nacked by broker (delivery_tag={tag})")
    confirmed.set()

# Step 3: Enable publisher confirms
channel.confirm_delivery(on_confirm)

# Step 4: Publish a message and wait for confirmation
channel.basic_publish(
    exchange='',
    routing_key='orders',
    body='Order #1234'
)
confirmed.wait(timeout=5)

connection.close()
```

#### Walkthrough

- **Confirmation callback** — `on_confirm` is called on the channel's worker thread for each `Basic.Ack` or `Basic.Nack` received from the broker. Use `isinstance` to tell the two apart. The `delivery_tag` identifies which published message the confirmation is for.

- **Enable confirms** — `channel.confirm_delivery(on_confirm)` puts the channel into confirm mode and registers the callback. This must be called before publishing.

- **Publish and wait** — `basic_publish` hands the message to the I/O thread and returns immediately. `confirmed.wait(timeout=5)` blocks the calling thread until the confirmation callback fires. If the broker explicitly rejects the message (e.g., a queue's overflow policy rejects new publishes), the callback receives a `Basic.Nack`. A broker crash or network failure causes a connection exception instead — the publication outcome is unknown in that case.

> **Note:** An unroutable message (no matching binding) is still **acknowledged** by the broker — the ACK only means "handled," not "routed." See Mandatory Publishing below to detect unroutable messages.

## Mandatory Publishing

When a published message cannot be routed to any queue (e.g., no matching binding exists), RabbitMQ silently discards it by default. Setting `mandatory=True` changes this behavior: the broker returns the unroutable message to the publisher.

> **Note:** When `mandatory=False` (the default), unroutable messages are discarded unless an [alternate exchange](11-message-recovery.md#alternate-exchange-ae) is configured on the publishing exchange.

```python
# producer.py

import time
import pika

# Step 1: Establish a connection to the RabbitMQ server
connection_param = pika.ConnectionParameters('localhost', port=5672)
connection = pika.Connection(connection_param)
channel = connection.channel()

# Step 2: Register a callback for returned messages
def on_return(ch, method, properties, body):
    print(f" [!] Message returned: {body.decode()} (reply_code={method.reply_code})")

channel.add_on_return_callback(on_return)

# Step 3: Publish with mandatory flag (exchange must already exist)
channel.basic_publish(
    exchange='direct_logs',
    routing_key='nonexistent_key',
    body='Important message',
    mandatory=True
)

print(" [x] Sent mandatory message")

time.sleep(1)  # allow time for the return callback
connection.close()
```

#### Walkthrough

- **Return callback** — `add_on_return_callback` registers a function that is called when a mandatory message cannot be routed. The callback receives the returned message body and metadata including `reply_code` and `reply_text` explaining why the message was returned. With `pika.Connection`, this callback fires on the background I/O thread.

- **Mandatory flag** — `mandatory=True` tells the broker to return the message if it cannot be routed to any queue. Without this flag, unroutable messages are silently discarded.

- **Exchange must exist** — Publishing to a nonexistent exchange causes a channel error, not a message return. The exchange (`direct_logs` here) must be declared before publishing — either in a [setup script](04-direct-exchange.md) or inline.

## Publisher Confirms + Mandatory

Publisher confirms and mandatory publishing protect against different failure scenarios.

- Confirms = broker **handled** it
- Mandatory = broker **routed** it.

For full reliability, use both together:

| Scenario | Confirms Only | Confirms + Mandatory |
|---|---|---|
| All destination queues accept the message | ✅ ACK | ✅ ACK |
| A destination queue rejects the message | ❌ NACK | ❌ NACK |
| No matching queue binding | ✅ ACK (message silently dropped) | Message returned, then ✅ ACK |
| Connection lost before confirmation | ⚠️ Unknown outcome | ⚠️ Unknown outcome |

<img src="../pics/rabbitmq_publisher_confirms_mandatory.png" alt="segment" width="900">

## Delivery Guarantees

The techniques in this chapter combine to provide **at-least-once delivery** (see [Message Delivery Semantics](01-message-brokers.md#message-delivery-semantics) for definitions). Without them, RabbitMQ defaults to at-most-once — messages may be lost but are never duplicated.

With at-least-once delivery, messages may be delivered more than once — for example, if the consumer processes a message successfully but crashes before the acknowledgment reaches the broker. Consumers should be designed to be **idempotent** (processing the same message twice produces the same result) or implement **deduplication** to prevent duplicate processing from causing unintended side effects.

---

[← Previous: Default Exchange](09-default-exchange.md) | [Next: Message Recovery →](11-message-recovery.md)
