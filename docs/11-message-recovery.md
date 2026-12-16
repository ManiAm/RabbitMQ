# Message Recovery

Message recovery handles messages that could not be delivered normally — either because no binding matched at the exchange, or because a message expired, was rejected, or exceeded a queue's limits. RabbitMQ provides two mechanisms:

| Feature | Alternate Exchange (AE) | Dead Letter Exchange (DLX) |
|---|---|---|
| **Purpose** | Catch unroutable messages | Catch failed or expired messages |
| **Trigger** | The exchange cannot route a message to any queue | Message expiration, rejection, or queue overflow |
| **Configured on** | The exchange (`alternate-exchange` argument) | The queue (`x-dead-letter-exchange` argument) |
| **Stage** | During initial message routing | After a queue-level event |
| **Use case** | Logging, auditing, or fallback routing | Debugging, retrying, or inspecting failed messages |

Both mechanisms allow RabbitMQ to redirect messages to alternative destinations instead of discarding them, provided the exchanges, bindings, and destination queues are properly configured.

<img src="../pics/exchange-others.png" alt="segment" width="750">

> **Note:** AE and DLX can also be configured through RabbitMQ **policies**, which allow changes without redeclaring exchanges or queues. The examples below use declaration arguments for clarity.

## Alternate Exchange (AE)

An alternate exchange catches messages that cannot be routed to any queue bound to the primary exchange. Instead of silently discarding unroutable messages, RabbitMQ forwards them to the configured AE.

The AE is typically declared as a **fanout** exchange so it captures all unroutable messages regardless of their routing key.

> **Note:** An alternate exchange and [mandatory publishing](10-message-reliability.md#mandatory-publishing) both handle unroutable messages, but differently. The AE is configured on the exchange and silently routes messages to a fallback queue. Mandatory publishing is set per message and notifies the publisher via a return callback. They can be used together — but if the AE successfully routes the message, RabbitMQ considers it routed and does **not** return it to the publisher. The return only triggers if both the primary exchange and the AE fail to route.

### Example

**setup.py** — Create the AE topology:

```python
# setup.py

import pika

# Step 1: Establish a connection to the RabbitMQ server
connection_param = pika.ConnectionParameters('localhost', port=5672)
connection = pika.Connection(connection_param)
channel = connection.channel()

# Step 2: Declare the alternate exchange (fanout catches all routing keys)
channel.exchange_declare(exchange='alternate_exchange', exchange_type='fanout')

# Step 3: Declare a queue for unroutable messages and bind it to the AE
channel.queue_declare(queue='unrouted_queue', durable=True)
channel.queue_bind(exchange='alternate_exchange', queue='unrouted_queue')

# Step 4: Declare the main exchange with the AE configured
channel.exchange_declare(
    exchange='main_exchange',
    exchange_type='direct',
    arguments={'alternate-exchange': 'alternate_exchange'}
)

# Step 5: Declare a normal destination queue for valid routing keys
channel.queue_declare(queue='normal_queue', durable=True)
channel.queue_bind(exchange='main_exchange', queue='normal_queue', routing_key='valid_key')

print(" [✓] Topology created: main_exchange (AE: alternate_exchange)")
print("     valid_key   → normal_queue")
print("     other keys  → alternate_exchange → unrouted_queue")
connection.close()
```

**producer.py** — Publish with both a valid and an invalid routing key:

```python
# producer.py

import pika

connection_param = pika.ConnectionParameters('localhost', port=5672)
connection = pika.Connection(connection_param)
channel = connection.channel()

# This message routes normally to normal_queue
channel.basic_publish(
    exchange='main_exchange',
    routing_key='valid_key',
    body='Normal message'
)
print(" [x] Sent 'valid_key' → normal_queue")

# This message has no matching binding → routed to AE → unrouted_queue
channel.basic_publish(
    exchange='main_exchange',
    routing_key='invalid_key',
    body='This message has no valid route'
)
print(" [x] Sent 'invalid_key' → alternate_exchange → unrouted_queue")

connection.close()
```

**consumer.py** — Consume from the fallback queue:

```python
# consumer.py

import threading
import pika

connection_param = pika.ConnectionParameters('localhost', port=5672)
connection = pika.Connection(connection_param)
channel = connection.channel()

def callback(ch, method, properties, body):
    print(f" [x] Unroutable message received: {body.decode()}")

channel.basic_consume(queue='unrouted_queue', on_message_callback=callback, auto_ack=True)

print(' [*] Waiting for unroutable messages. To exit press CTRL+C')
try:
    threading.Event().wait()
except KeyboardInterrupt:
    connection.close()
```

#### Setup Walkthrough

- **Declare the AE** — A fanout exchange named `alternate_exchange`. Fanout is used because unroutable messages can have any routing key — fanout ignores the key and delivers to all bound queues.

- **Declare the fallback queue** — A durable queue named `unrouted_queue` bound to the AE. All unroutable messages end up here for inspection or logging.

- **Declare the main exchange with AE** — The `alternate-exchange` argument tells RabbitMQ: "if a message published to `main_exchange` cannot be routed, forward it to `alternate_exchange` instead of discarding it." The [default exchange](09-default-exchange.md) (`""`) does not support alternate exchange configuration.

- **Declare a normal queue** — A durable queue named `normal_queue` bound to `main_exchange` with routing key `valid_key`. This demonstrates both paths: messages with `valid_key` route normally, while other keys fall through to the AE.

| Routing key | Path | Destination |
|---|---|---|
| `valid_key` | `main_exchange` | `normal_queue` |
| `invalid_key` | `main_exchange` → `alternate_exchange` | `unrouted_queue` |

## Dead Letter Exchange (DLX)

A dead letter exchange receives messages that a queue cannot or should not continue to hold. A message is "dead-lettered" when:

- The **queue overflows** — the queue's [length limit](13-accumulating-backlog.md#set-queue-length-limits) (`x-max-length` or `x-max-length-bytes`) is exceeded. The behavior depends on the queue's overflow policy: `drop-head` (default) removes the oldest message, `reject-publish` rejects the incoming message, and `reject-publish-dlx` rejects and dead-letters it.

- It **expires** — the message remains waiting in the queue beyond its [TTL](13-accumulating-backlog.md#set-message-ttl) (per-message `expiration` or the queue's `x-message-ttl`). Once a message is delivered to a consumer, TTL no longer applies.

- It is **rejected** — a consumer calls `basic_nack` or `basic_reject` with `requeue=False` (see [Negative Acknowledgments](10-message-reliability.md#3-negative-acknowledgments)).

Instead of discarding the message, RabbitMQ routes it to the configured DLX, which delivers it to a **dead letter queue (DLQ)** for later inspection, debugging, or retry.

### Example

**setup.py** — Create the DLX topology:

```python
# setup.py

import pika

# Step 1: Establish a connection to the RabbitMQ server
connection_param = pika.ConnectionParameters('localhost', port=5672)
connection = pika.Connection(connection_param)
channel = connection.channel()

# Step 2: Declare the dead letter exchange
channel.exchange_declare(exchange='dlx_exchange', exchange_type='direct')

# Step 3: Declare the dead letter queue and bind it to the DLX
channel.queue_declare(queue='dead_letter_queue', durable=True)
channel.queue_bind(queue='dead_letter_queue', exchange='dlx_exchange', routing_key='dlx_routing')

# Step 4: Declare the main queue with DLX settings
channel.queue_declare(
    queue='task_queue',
    durable=True,
    arguments={
        'x-dead-letter-exchange': 'dlx_exchange',
        'x-dead-letter-routing-key': 'dlx_routing',
        'x-message-ttl': 5000  # messages expire after 5 seconds
    }
)

print(" [✓] Topology created: task_queue → dlx_exchange → dead_letter_queue")
connection.close()
```

**producer.py** — Publish a message that will expire:

```python
# producer.py

import pika

connection_param = pika.ConnectionParameters('localhost', port=5672)
connection = pika.Connection(connection_param)
channel = connection.channel()

channel.basic_publish(
    exchange='',
    routing_key='task_queue',
    body='This message will expire and go to DLX'
)

print(" [x] Sent message to task_queue (TTL: 5 seconds)")
connection.close()
```

**consumer.py** — Consume from the dead letter queue:

```python
# consumer.py

import threading
import pika

connection_param = pika.ConnectionParameters('localhost', port=5672)
connection = pika.Connection(connection_param)
channel = connection.channel()

def callback(ch, method, properties, body):
    print(f" [x] Dead-lettered message received: {body.decode()}")
    headers = properties.headers or {}
    if 'x-death' in headers:
        death = headers['x-death'][0]
        print(f"     Reason: {death['reason']}")
        print(f"     Original queue: {death['queue']}")
        print(f"     Count: {death['count']}")

channel.basic_consume(queue='dead_letter_queue', on_message_callback=callback, auto_ack=True)

print(' [*] Waiting for dead-lettered messages. To exit press CTRL+C')
try:
    threading.Event().wait()
except KeyboardInterrupt:
    connection.close()
```

#### Setup Walkthrough

- **Declare the DLX** — A direct exchange named `dlx_exchange`. Dead-lettered messages are routed here with the routing key `dlx_routing`.

- **Declare the DLQ** — A durable queue named `dead_letter_queue` bound to the DLX. Failed messages end up here.

- **Declare the main queue with DLX** — The `x-dead-letter-exchange` argument tells RabbitMQ where to send dead-lettered messages. `x-dead-letter-routing-key` overrides the original routing key. `x-message-ttl` sets a 5-second expiration — if a message remains waiting in the queue beyond this period, it expires and is dead-lettered.

#### Consumer Walkthrough

- **`x-death` header** — When a message is dead-lettered, RabbitMQ adds an `x-death` header containing dead-lettering history. The most recent entry appears first. Key fields:

| Field | Description |
|---|---|
| `reason` | Why the message was dead-lettered (`expired`, `rejected`, or `maxlen`) |
| `queue` | The queue from which the message was dead-lettered |
| `count` | Number of dead-lettering events for this queue and reason |
| `time` | Timestamp of the first event for this queue and reason |
| `exchange` | The exchange the message was published to before dead-lettering |
| `routing-keys` | The original routing keys of the message |

---

[← Previous: Message Reliability](10-message-reliability.md) | [Next: Client Properties →](12-client-properties.md)
