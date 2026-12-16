# Topic Exchange

A topic exchange routes messages to queues based on **pattern matching** between the message's routing key and the routing key pattern of each queue binding. This makes it more flexible than a [direct exchange](04-direct-exchange.md), which only supports exact matches.

## How It Works

1. A queue is bound to a topic exchange with a **routing key pattern**.
2. A producer publishes a message to the exchange with a **routing key**.
3. The exchange delivers the message to every queue whose routing key pattern matches the message's routing key. If multiple bindings on the same queue match, the queue still receives only one copy of the message.

### Routing Key Structure

Routing keys in a topic exchange are composed of **words separated by dots** (`.`). Each word represents a logical segment:

    info.system
    info.network.device
    order.created.us

### Wildcard Patterns

Bindings use patterns with two wildcards:

| Wildcard | Matches            | Example Pattern | Matches                   | Does Not Match |
|----------|--------------------|-----------------|---------------------------|----------------|
| `*`      | Exactly one word   | `kern.*`        | `kern.info`, `kern.error` | `kern.info.critical` |
| `#`      | Zero or more words | `kern.#`        | `kern`, `kern.info`, `kern.info.critical` | `network.info` |

Two special cases worth noting:

- A binding pattern of `#` matches every routing key, so the queue receives all messages regardless of their routing key.
- A binding pattern with no wildcards behaves like a direct exchange — it matches only the exact routing key.

## Topic Exchange in Action

<img src="../pics/exchange_topic.png" alt="Topic exchange routing" width="850">

The diagram above shows a stock trading system built with a topic exchange. Three queues are bound with different routing key patterns:

- `sell queue` is bound with routing key `queue.sell` — receives only sell orders.
- `buy queue` is bound with routing key `queue.buy` — receives only buy orders.
- `all queue` is bound with routing key `queue.*` — uses the `*` wildcard to receive both `queue.sell` and `queue.buy` messages.

Five stock trading applications publish messages to the topic exchange. The exchange evaluates each message's routing key against the binding patterns:

- A message with routing key `queue.sell` → delivered to both `sell queue` (exact match) and `all queue` (wildcard match).
- A message with routing key `queue.buy` → delivered to both `buy queue` (exact match) and `all queue` (wildcard match).

The `all queue` acts as a catch-all — its `queue.*` pattern captures both buy and sell orders, while the specific queues receive only their relevant messages. Note that `queue.*` matches routing keys with exactly two words. If orders used deeper keys like `queue.sell.us`, you would need `queue.#` to match them.

## Use Cases

Topic exchanges are ideal when messages need to be routed based on categories, regions, or hierarchical criteria:

- **Categorized logging** — Routing keys like `app.server1.error` or `app.database.warning` allow consumers to subscribe to `#.error` (all errors), `app.server1.#` (all server1 logs), or `app.#` (all application logs).

- **Regional routing** — Routing keys like `order.created.us` or `order.created.eu` allow queues to process only orders relevant to specific regions using patterns like `order.created.*` (all regions) or `order.*.eu` (all EU events).

- **Microservice filtering** — A user service consumes from a queue bound with `user.#` while an order service consumes from a queue bound with `order.#`, so each service receives only messages belonging to its event hierarchy.

## Example: Logging System

The following example uses [Pika](https://pika.readthedocs.io/) 1.5 or later to build a logging system with a topic exchange. Building on the [direct exchange example](04-direct-exchange.md#example-logging-system), this version uses dot-separated routing keys and wildcard patterns for more flexible routing.

The example is split into three scripts:

1. **Setup** — Creates the exchange, queue, and binding.
2. **Producer** — Publishes messages to the exchange.
3. **Consumer** — Listens for messages from the queue.

### Setup

```python
# setup.py

import pika

# Step 1: Establish a connection to the RabbitMQ server
connection_param = pika.ConnectionParameters('localhost', port=5672)
connection = pika.Connection(connection_param)
channel = connection.channel()

# Step 2: Declare a topic exchange
exchange_name = 'topic_logs'
channel.exchange_declare(exchange=exchange_name, exchange_type='topic')

# Step 3: Declare a durable queue
queue_name = 'info_queue'
channel.queue_declare(queue=queue_name, durable=True)

# Step 4: Bind the queue to the exchange with routing key pattern 'info.#'
channel.queue_bind(exchange=exchange_name, queue=queue_name, routing_key='info.#')

print(" [✓] Topology created: exchange 'topic_logs', queue 'info_queue', binding routing key 'info.#'")

connection.close()
```

Run the setup:

    $ python3 setup.py
    [✓] Topology created: exchange 'topic_logs', queue 'info_queue', binding routing key 'info.#'

After running the setup, you can verify the topology in the RabbitMQ management UI (see [Installing RabbitMQ](03-rabbitmq-install.md#rabbitmq-management-plugin)).

#### Setup Walkthrough

- **Declare the exchange** — Creates a topic exchange named `topic_logs`.

- **Declare the queue** — Creates a durable queue named `info_queue`. Starting with RabbitMQ 4.3, non-durable, non-exclusive classic queues are disabled by default (see [Message Reliability](10-message-reliability.md)).

- **Bind the queue** — Associates `info_queue` with the `topic_logs` exchange using the routing key pattern `info.#`. The `#` wildcard matches zero or more words, so this queue receives any message whose routing key has `info` as its first word — including `info`, `info.system`, and `info.network.device`. A key like `information` does not match because topic exchanges compare whole dot-separated words, not string prefixes.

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
    print(f" [x] Received [{method.routing_key}]: {body.decode()}")

# Step 3: Start consuming messages from the queue
channel.basic_consume(queue='info_queue', on_message_callback=callback, auto_ack=True)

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

- **Callback with routing key** — Unlike the direct exchange example, the callback prints the routing key alongside the message body using `method.routing_key`. This is useful because the queue receives messages with different routing keys (e.g., `info`, `info.system`, `info.network`), and the routing key provides context about the message's category or subsystem.

- **Start consuming** — Same pattern as the [direct exchange consumer](04-direct-exchange.md#consumer). `auto_ack=True` means messages are acknowledged on delivery (see [Consumer Acknowledgments](10-message-reliability.md#consumer-acknowledgments)). `threading.Event().wait()` keeps the script running.

### Producer

```python
# producer.py

import pika

# Step 1: Establish a connection to the RabbitMQ server
connection_param = pika.ConnectionParameters('localhost', port=5672)
connection = pika.Connection(connection_param)
channel = connection.channel()

# Step 2: Publish messages with different routing keys
exchange_name = 'topic_logs'
channel.basic_publish(exchange=exchange_name, routing_key='info', body='Info log')
channel.basic_publish(exchange=exchange_name, routing_key='info.system', body='System Info log')
channel.basic_publish(exchange=exchange_name, routing_key='info.network', body='Network Info log')
channel.basic_publish(exchange=exchange_name, routing_key='warning.disk', body='Warning log')
channel.basic_publish(exchange=exchange_name, routing_key='error.auth', body='Error log')

print(" [x] Sent logs to topic exchange")

connection.close()
```

Run the producer:

    $ python3 producer.py
    [x] Sent logs to topic exchange

On the consumer side, only messages whose routing key matches the `info.#` pattern are received:

    [x] Received [info]: Info log
    [x] Received [info.system]: System Info log
    [x] Received [info.network]: Network Info log

The `warning.disk` and `error.auth` messages are not routed to `info_queue` because they do not match the `info.#` binding pattern. Since no other matching bindings exist, RabbitMQ silently discards these messages by default (see [Best Practices](04-direct-exchange.md#best-practices) in the direct exchange doc for ways to handle unroutable messages).

#### Producer Walkthrough

- **Publish messages** — Sends five messages to the `topic_logs` exchange, each with a different dot-separated routing key. The exchange evaluates each routing key against the binding pattern `info.#`:

    | Routing Key | Matches `info.#`? | Delivered? |
    |---|---|---|
    | `info` | ✅ `#` matches zero words | Yes |
    | `info.system` | ✅ `#` matches `system` | Yes |
    | `info.network` | ✅ `#` matches `network` | Yes |
    | `warning.disk` | ❌ First word is not `info` | No |
    | `error.auth` | ❌ First word is not `info` | No |

---

[← Previous: Direct Exchange](04-direct-exchange.md) | [Next: Fanout Exchange →](06-fanout-exchange.md)
