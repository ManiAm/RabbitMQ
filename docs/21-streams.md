# Streams

With [classic](17-cluster.md) and [quorum queues](20-quorum-queues.md), a message is removed from the queue once a consumer acknowledges it. Each message is delivered to one consumer at a time, and once acknowledged, it is gone. This is called **destructive consumption**.

A **stream** works differently. It is a **durable, replicated, append-only log** where messages are never removed by consumers. Every consumer reads independently from the log, and the same messages can be read over and over — by the same consumer or by different ones. Messages are only removed when a **retention policy** (age or size limit) triggers cleanup.

<img src="../pics/stream-overview.png" alt="segment" width="500">

> This model is similar to [Apache Kafka](https://kafka.apache.org/)'s log-based approach.

## Streams vs. Queues

Streams and queues solve different problems:

| Feature | Classic / Quorum Queue | Stream |
|---|---|---|
| **Consumption model** | Destructive — message removed after acknowledgment | Non-destructive — message stays in the log |
| **Multiple consumers** | Compete for messages ([round-robin](14-competing-consumers.md)) | Each consumer reads independently from the log |
| **Replay** | Not possible — consumed messages are gone | Consumers can re-read from any offset or timestamp |
| **Ordering** | FIFO per queue, but redeliveries may reorder | Strict append-only ordering preserved |
| **Retention** | Until acknowledged (or [TTL](13-accumulating-backlog.md#set-message-ttl)/[length limit](13-accumulating-backlog.md#set-queue-length-limits) applies) | Until retention policy removes them (age or size) |
| **Throughput** | Optimized for per-message delivery and processing | Optimized for high-throughput sequential writes and reads |

## How It Works

1. A stream is declared the same way as a queue — using `queue_declare` with `x-queue-type: stream`.
2. Producers publish messages to the stream through an exchange or directly via the [default exchange](09-default-exchange.md).
3. Consumers attach to the stream with an **offset** that determines where to start reading.
4. Each consumer tracks its own position independently — consuming does not remove messages.

### Offsets

An offset determines where a consumer starts reading from the stream. RabbitMQ supports several offset types:

| Offset | Example | Meaning |
|---|---|---|
| `first` | `'first'` | Start from the earliest retained message |
| `last` | `'last'` | Start from the most recently written chunk |
| `next` | `'next'` | Start from messages published after the consumer attaches (default) |
| Numeric | `500` | Start from a specific offset in the log |
| Timestamp | POSIX seconds | Start from approximately the specified arrival time |
| Interval | `'1h'`, `'30m'`, `'7D'` | Start from a relative time before now (same units as `x-max-age`: `Y`, `M`, `D`, `h`, `m`, `s`) |

A numeric offset outside the retained range is clamped to the nearest available boundary. Timestamp-based consumption attaches at a chunk boundary and may include messages published slightly before the specified time.

> **Note:** Streams can be accessed through AMQP 0-9-1, AMQP 1.0, and the dedicated RabbitMQ Stream Protocol. The examples below use AMQP 0-9-1 via Pika.

## Retention Policies

Since messages are not removed by consumption, streams use retention policies to control storage growth.

A stream does not store all its messages in a single file. Instead, it divides its log into a series of size-limited files called **segments**. As producers publish messages, RabbitMQ appends them to the active segment. When the segment reaches its configured size threshold, RabbitMQ closes it and creates a new one. Retention works by deleting entire segments — not individual messages.

<img src="../pics/retension.png" alt="segment" width="700">

The following arguments control retention:

- **Max size** (`x-max-length-bytes`) — When the total stream size exceeds this limit, eligible older segments are deleted.

- **Max age** (`x-max-age`) — Segments that exceed the specified retention duration (e.g., `1h`, `7D`) become eligible for deletion.

- **Segment size** (`x-stream-max-segment-size-bytes`) — Controls the size of individual segment files. Smaller segments provide finer retention granularity. The default is 500 MB.

Age and size limits can be set together. Without either, the stream continues to grow until available storage is exhausted.

> **Note:** Retention is evaluated at segment granularity, including when segments roll over. On an idle stream, old messages may remain beyond the configured retention period. RabbitMQ always retains at least one nonempty segment, even if a retention limit has been exceeded.

## Use Cases

Streams are ideal for scenarios where multiple consumers need independent access to the same data:

- **Event sourcing** — Replay retained events to rebuild application state or populate a new service.

- **Fan-out at scale** — When many consumers need the same messages, streams avoid the overhead of creating a separate queue per consumer (unlike the [fanout exchange](06-fanout-exchange.md) pattern with exclusive queues).

- **Audit and compliance** — Retain messages for a defined period for auditing, regardless of whether they have been processed.

- **Large backlogs** — Streams handle large volumes of retained messages more efficiently than classic queues because they write sequentially to disk.

## Example: Event Stream

The following example uses [Pika](https://pika.readthedocs.io/) 1.5 or later to publish and consume messages from a stream using AMQP 0-9-1. The example is split into three scripts:

1. **Setup** — Declares the stream with a retention policy.
2. **Producer** — Publishes messages to the stream.
3. **Consumer** — Reads messages from the stream starting at a specified offset.

### Setup

```python
# setup.py

import pika

# Step 1: Establish a connection to the RabbitMQ server
connection_param = pika.ConnectionParameters('localhost', port=5672)
connection = pika.Connection(connection_param)
channel = connection.channel()

# Step 2: Declare a stream with a retention policy
stream_name = 'events'
channel.queue_declare(
    queue=stream_name,
    durable=True,
    arguments={
        'x-queue-type': 'stream',
        'x-max-length-bytes': 500_000_000,           # 500 MB max size
        'x-max-age': '7D',                            # Keep messages for 7 days
        'x-stream-max-segment-size-bytes': 50_000_000  # 50 MB segments
    }
)

print(f" [✓] Stream '{stream_name}' declared with 500 MB / 7-day retention")

connection.close()
```

Run the setup:

    $ python3 setup.py
    [✓] Stream 'events' declared with 500 MB / 7-day retention

#### Setup Walkthrough

- **Declare the stream** — Uses `queue_declare` with `x-queue-type: stream` in the `arguments` to create a stream instead of a classic queue. The stream is always durable (`durable=True` is required for streams).

- **Retention policy** — `x-max-length-bytes` limits total disk usage to 500 MB, and `x-max-age: 7D` removes segments older than 7 days. `x-stream-max-segment-size-bytes` sets each segment to 50 MB so that retention has finer cleanup granularity — without it, the default segment size is 500 MB (the same as the total stream size), and retention would never reclaim space until the single segment is full.

### Producer

```python
# producer.py

import pika

# Step 1: Establish a connection to the RabbitMQ server
connection_param = pika.ConnectionParameters('localhost', port=5672)
connection = pika.Connection(connection_param)
channel = connection.channel()

# Step 2: Publish messages to the stream via the default exchange
stream_name = 'events'
for i in range(1, 6):
    message = f'Event {i}'
    channel.basic_publish(exchange='', routing_key=stream_name, body=message)
    print(f" [x] Sent: {message}")

connection.close()
```

Run the producer:

    $ python3 producer.py
    [x] Sent: Event 1
    [x] Sent: Event 2
    [x] Sent: Event 3
    [x] Sent: Event 4
    [x] Sent: Event 5

#### Producer Walkthrough

- **Publish via the default exchange** — Messages are published with `exchange=''` and `routing_key='events'`, routing them to the `events` stream through the [default exchange](09-default-exchange.md).

### Consumer

```python
# consumer.py

import threading
import pika

# Step 1: Establish a connection to the RabbitMQ server
connection_param = pika.ConnectionParameters('localhost', port=5672)
connection = pika.Connection(connection_param)
channel = connection.channel()

# Step 2: Set QoS (required for stream consumers)
channel.basic_qos(prefetch_count=100)

# Step 3: Define the callback function for incoming messages
def callback(ch, method, properties, body):
    offset = properties.headers['x-stream-offset']
    print(f" [x] Offset {offset}: {body.decode()}")
    ch.basic_ack(delivery_tag=method.delivery_tag)

# Step 4: Start consuming from the beginning of the stream
channel.basic_consume(
    queue='events',
    on_message_callback=callback,
    arguments={'x-stream-offset': 'first'}
)

print(' [*] Reading from stream. To exit press CTRL+C')
try:
    threading.Event().wait()
except KeyboardInterrupt:
    connection.close()
```

Run the consumer:

    $ python3 consumer.py
    [*] Reading from stream. To exit press CTRL+C
    [x] Offset 0: Event 1
    [x] Offset 1: Event 2
    [x] Offset 2: Event 3
    [x] Offset 3: Event 4
    [x] Offset 4: Event 5

You can run the consumer again — it reads the same messages from the beginning because the stream retains them. You can also run multiple consumers simultaneously, each reading independently.

#### Consumer Walkthrough

- **Set QoS (required)** — `basic_qos(prefetch_count=100)` is **required** for stream consumers over AMQP 0-9-1. Without it, RabbitMQ rejects the consumer. The prefetch count controls how many messages the broker sends before waiting for acknowledgments.

- **Stream offset** — `arguments={'x-stream-offset': 'first'}` tells RabbitMQ to start reading from the earliest retained message. See the [Offsets](#offsets) table for all supported values.

- **Stream offset vs delivery tag** — `properties.headers['x-stream-offset']` is the message's permanent position in the stream. It is 0-indexed, stable across connections, and can be used for replay. `method.delivery_tag` is a channel-scoped AMQP delivery identifier used only for `basic_ack` (see [Consumer Acknowledgments](10-message-reliability.md#consumer-acknowledgments)). Do not confuse the two.

- **Acknowledgment as credit** — `basic_ack` is **required** for stream consumers. Unlike queue consumers — where an ack means "I processed this, remove it" — with streams, an ack acts as a **credit mechanism**: it tells the broker to send more messages. Without acks, the consumer stops receiving after the prefetch count is exhausted. `auto_ack=True` must not be used with streams.

- **Non-destructive** — Acknowledging a stream message does not remove it. The same messages remain available for other consumers or for replaying.

- **Offset tracking** — With AMQP 0-9-1, acknowledging a message does **not** persist the consumer's restart position. If the consumer disconnects and reconnects, it must specify where to resume using `x-stream-offset`. To resume from where it left off, the application should store the last processed offset externally (e.g., in a database) and reconnect with that value + 1. RabbitMQ's dedicated [Stream Protocol](https://www.rabbitmq.com/docs/stream) provides built-in server-side offset tracking.

---

[← Previous: Quorum Queues](20-quorum-queues.md) | [Next: Federation →](22-federation.md)
