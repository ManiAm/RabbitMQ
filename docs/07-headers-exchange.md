# Headers Exchange

A headers exchange routes messages based on **message header attributes** instead of routing keys. The exchange compares the headers attached to a message against the headers specified in each queue binding to determine where to route the message. This makes it suitable for routing based on multiple attributes that are easier to express as key-value pairs than as a single routing key.

> Message headers are covered in detail in [Message Properties](08-message-properties.md).

## How It Works

1. A queue is bound to a headers exchange with a set of **header key-value pairs** and an optional **`x-match`** argument.
2. A producer publishes a message to the exchange with **headers** in the message properties. The routing key is ignored.
3. The exchange compares the message headers against each binding's headers and delivers the message to every queue whose headers match according to its `x-match` rule.

### The `x-match` Argument

Each binding can include a special `x-match` argument that controls how headers are compared. If omitted, RabbitMQ defaults to `all`.

| `x-match` | Rule |
|---|---|
| `all` | **Every** header in the binding must be present in the message with a matching value |
| `any` | **At least one** header in the binding must match |

For example, given a binding with headers `source: auth` and `level: error`:

| Message Headers | `all` | `any` |
|---|---|---|
| `source: auth`, `level: error` | ✅ Both match | ✅ Both match |
| `source: auth`, `level: warning` | ❌ `level` does not match | ✅ `source` matches |
| `source: payment`, `level: error` | ❌ `source` does not match | ✅ `level` matches |
| `source: payment`, `level: warning` | ❌ Neither matches | ❌ Neither matches |

> **Note:** The message can contain additional headers beyond those in the binding — only the binding's headers need to match. The `x-match` argument itself is always excluded from the comparison. By default, header names beginning with `x-` are also excluded. RabbitMQ supports two additional values — `all-with-x` and `any-with-x` — that include `x-`‑prefixed headers in the matching.

## Headers Exchange in Action

<img src="../pics/exchange_headers.png" alt="Headers exchange routing" width="850">

The diagram above shows a log routing system built with a headers exchange. Three producers publish messages with different header combinations, and three queues are bound with different matching criteria:

- `auth_error_queue` — bound with `x-match: all`, `source: auth`, `level: error`. Consumed by a **Security Alert** service. Only messages with **both** `source: auth` and `level: error` are routed here.
- `auth_or_error_queue` — bound with `x-match: any`, `source: auth`, `level: error`. Consumed by a **Log Monitor** service. Messages with **either** `source: auth` or `level: error` (or both) are routed here.
- `auth_info_queue` — bound with `x-match: all`, `source: auth`, `level: info`. Consumed by an **Audit Log** service. Only messages with **both** `source: auth` and `level: info` are routed here.

Three applications publish messages to the headers exchange. The exchange evaluates each message's headers against the binding criteria:

- **Application 1** (`source: auth`, `level: error`) → delivered to `auth_error_queue` (both headers match `all`) and `auth_or_error_queue` (both headers match `any`).
- **Application 2** (`source: payment`, `level: error`) → delivered to `auth_or_error_queue` only (`level: error` satisfies `any`). The other two queues require `source: auth`.
- **Application 3** (`source: auth`, `level: info`) → delivered to `auth_or_error_queue` (`source: auth` satisfies `any`) and `auth_info_queue` (both headers match `all`).

This demonstrates the difference between `all` and `any`: the `auth_or_error_queue` with `x-match: any` receives messages from all three producers because each message matches at least one of its binding headers. The other two queues with `x-match: all` are more selective — they only receive messages where every binding header matches.


## Use Cases

Headers exchanges are useful when routing depends on multiple attributes:

- **Multi-attribute routing** — Route messages based on combinations like `region: us-west` and `type: update`, instead of constructing composite routing keys like `us-west.update`.

- **Flexible filtering** — When routing depends on optional or independent attributes, headers allow matching selected attributes without requiring a predefined routing key structure.

- **Metadata-based routing** — Route based on custom message headers such as `format: pdf` or `severity: critical`, keeping routing criteria separate from the message body.

## Example: Log Routing System

The following example uses [Pika](https://pika.readthedocs.io/) 1.5 or later to build a log routing system with a headers exchange. Messages are routed based on their `source` and `level` headers rather than a routing key.

The example is split into three scripts:

1. **Setup** — Creates the exchange, queue, and binding.
2. **Consumer** — Listens for messages from the queue.
3. **Producer** — Publishes messages with different headers.

### Setup

```python
# setup.py

import pika

# Step 1: Establish a connection to the RabbitMQ server
connection_param = pika.ConnectionParameters('localhost', port=5672)
connection = pika.Connection(connection_param)
channel = connection.channel()

# Step 2: Declare a headers exchange
exchange_name = 'headers_logs'
channel.exchange_declare(exchange=exchange_name, exchange_type='headers')

# Step 3: Declare a durable queue
queue_name = 'auth_error_queue'
channel.queue_declare(queue=queue_name, durable=True)

# Step 4: Bind the queue with header matching criteria
bind_args = {
    'x-match': 'all',
    'source': 'auth',
    'level': 'error'
}
channel.queue_bind(exchange=exchange_name, queue=queue_name, routing_key='', arguments=bind_args)

print(" [✓] Topology created: exchange 'headers_logs', queue 'auth_error_queue'")

connection.close()
```

Run the setup:

    $ python3 setup.py
    [✓] Topology created: exchange 'headers_logs', queue 'auth_error_queue'

After running the setup, you can verify the topology in the RabbitMQ management UI (see [Installing RabbitMQ](03-rabbitmq-install.md#rabbitmq-management-plugin)).

#### Setup Walkthrough

- **Declare the exchange** — Creates a headers exchange named `headers_logs`.

- **Declare the queue** — Creates a durable queue named `auth_error_queue`. Starting with RabbitMQ 4.3, non-durable, non-exclusive classic queues are disabled by default (see [Message Reliability](10-message-reliability.md)).

- **Bind the queue** — Associates `auth_error_queue` with the `headers_logs` exchange using header matching criteria instead of a routing key. The `bind_args` dictionary specifies:
    - `x-match: all` — the message must match **all** listed headers.
    - `source: auth` — the message must have a `source` header with value `auth`.
    - `level: error` — the message must have a `level` header with value `error`.

    Only messages that satisfy both conditions are routed to this queue.

### Consumer

```python
# consumer.py

import threading
import pika

# Step 1: Establish a connection to the RabbitMQ server
connection_param = pika.ConnectionParameters('localhost', port=5672)
connection = pika.Connection(connection_param)
channel = connection.channel()

# Step 2: Define the callback function for incoming messages
def callback(ch, method, properties, body):
    print(f" [x] Received: {body.decode()} | Headers: {properties.headers}")

# Step 3: Start consuming messages from the queue
channel.basic_consume(queue='auth_error_queue', on_message_callback=callback, auto_ack=True)

print(' [*] Waiting for messages. To exit press CTRL+C')
try:
    threading.Event().wait()
except KeyboardInterrupt:
    connection.close()
```

Run the consumer:

    $ python3 consumer.py
    [*] Waiting for messages. To exit press CTRL+C

#### Consumer Walkthrough

- **Callback with headers** — The callback prints the message body alongside its headers using `properties.headers`. This confirms which headers were attached to each received message.

- **Start consuming** — Same pattern as previous examples. `auto_ack=True` means messages are acknowledged on delivery (see [Consumer Acknowledgments](10-message-reliability.md#consumer-acknowledgments)). `threading.Event().wait()` keeps the script running.

### Producer

```python
# producer.py

import pika

# Step 1: Establish a connection to the RabbitMQ server
connection_param = pika.ConnectionParameters('localhost', port=5672)
connection = pika.Connection(connection_param)
channel = connection.channel()

# Step 2: Publish messages with different headers
exchange_name = 'headers_logs'

channel.basic_publish(
    exchange=exchange_name,
    routing_key='',
    body='Auth login failed',
    properties=pika.BasicProperties(headers={'source': 'auth', 'level': 'error'}))

channel.basic_publish(
    exchange=exchange_name,
    routing_key='',
    body='Auth token expired',
    properties=pika.BasicProperties(headers={'source': 'auth', 'level': 'error', 'region': 'us'}))

channel.basic_publish(
    exchange=exchange_name,
    routing_key='',
    body='Auth session started',
    properties=pika.BasicProperties(headers={'source': 'auth', 'level': 'info'}))

channel.basic_publish(
    exchange=exchange_name,
    routing_key='',
    body='Payment declined',
    properties=pika.BasicProperties(headers={'source': 'payment', 'level': 'error'}))

print(" [x] Sent messages to headers exchange")

connection.close()
```

Run the producer:

    $ python3 producer.py
    [x] Sent messages to headers exchange

On the consumer side, only messages whose headers satisfy the binding criteria (`source: auth` **and** `level: error`) are received:

    [x] Received: Auth login failed | Headers: {'source': 'auth', 'level': 'error'}
    [x] Received: Auth token expired | Headers: {'source': 'auth', 'level': 'error', 'region': 'us'}

The other two messages are not delivered:

- **Auth session started** — has `source: auth` but `level: info` instead of `level: error`.
- **Payment declined** — has `level: error` but `source: payment` instead of `source: auth`.

Since no other matching bindings exist, RabbitMQ silently discards these messages by default (see [Best Practices](04-direct-exchange.md#best-practices) in the direct exchange doc for ways to handle unroutable messages).

#### Producer Walkthrough

- **Publish messages** — Sends four messages to the `headers_logs` exchange, each with different headers. The routing key is empty (`routing_key=''`) because headers exchanges ignore routing keys. Headers are set via `pika.BasicProperties(headers={...})`. The exchange evaluates each message's headers against the binding criteria:

    | Message | Headers | Match? | Why |
    |---|---|---|---|
    | Auth login failed | `source: auth`, `level: error` | ✅ | Both headers match |
    | Auth token expired | `source: auth`, `level: error`, `region: us` | ✅ | Both required headers match; extra headers are ignored |
    | Auth session started | `source: auth`, `level: info` | ❌ | `level` does not match |
    | Payment declined | `source: payment`, `level: error` | ❌ | `source` does not match |

---

[← Previous: Fanout Exchange](06-fanout-exchange.md) | [Next: Message Properties →](08-message-properties.md)
