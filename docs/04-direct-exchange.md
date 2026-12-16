# Direct Exchange

A direct exchange routes messages to queues based on an **exact match** between the message's routing key and the routing key of each queue binding. It is one of the fundamental exchange types in RabbitMQ.

## How It Works

1. A queue is bound to a direct exchange with a **routing key**.
2. A producer publishes a message to the exchange with a **routing key**.
3. The exchange delivers the message to every queue whose binding routing key matches the message's routing key exactly.

## Direct Exchange in Action

<img src="../pics/exchange_direct.png" alt="Direct exchange routing" width="850">

The diagram above shows a logging system built with a direct exchange. Three queues are created to store messages by severity level:

- `error queue` — holds error messages, consumed by an **Alert System** that triggers notifications.
- `warning queue` — holds warning messages.
- `info queue` — holds informational messages, consumed by a **Log Collector** that archives logs.

Each queue is bound to the same direct exchange, but with a different routing key:

- `error queue` is bound with routing key `error`
- `warning queue` is bound with routing key `warning`
- `info queue` is bound with routing key `info`

Five different producer applications publish messages to the direct exchange. Each message includes a routing key that indicates its severity level. The exchange inspects the routing key of each incoming message and routes it to the queue whose binding has a matching routing key:

- Application 1 publishes with routing key `error` → message goes to `error queue`
- Application 2 publishes with routing key `info` → message goes to `info queue`
- Application 3 publishes with routing key `info` → message goes to `info queue`
- Application 4 publishes with routing key `info` → message goes to `info queue`
- Application 5 publishes with routing key `warning` → message goes to `warning queue`

## Routing Behavior

- **One-to-one** — The example above uses one-to-one routing: each queue is bound with a unique routing key (`error`, `warning`, or `info`), so a message published with any of these keys is routed to exactly one queue.

    However, a direct exchange also supports other routing behaviors:

- **One-to-many** — If multiple queues are bound with the same routing key, the exchange delivers a copy of the message to each of them. For example, if both an `alert queue` and an `audit queue` are bound with routing key `error`, a message published with that key is delivered to both queues.

- **Multiple bindings** — A single queue can be bound to the same direct exchange with multiple routing keys, allowing it to receive messages with any of those keys. For example, if `audit queue` is bound with both `error` and `warning`, it receives messages published with either routing key.

## Example: Logging System

The following example uses [Pika](https://pika.readthedocs.io/) 1.5 or later, a Python client library for RabbitMQ, to build a logging system with a direct exchange. The example is split into three scripts, each with a clear responsibility:

1. **Setup** — Creates the exchange, queue, and binding (the messaging topology).
2. **Producer** — Publishes messages to the exchange.
3. **Consumer** — Listens for messages from the queue.

### Setup

Before any messages can flow, the messaging topology must exist. This script creates the exchange, declares the queue, and binds the queue to the exchange with a routing key.

```python
# setup.py

import pika

# Step 1: Establish a connection to the RabbitMQ server
connection_param = pika.ConnectionParameters('localhost', port=5672)
connection = pika.Connection(connection_param)
channel = connection.channel()

# Step 2: Declare a direct exchange
exchange_name = 'direct_logs'
channel.exchange_declare(exchange=exchange_name, exchange_type='direct')

# Step 3: Declare a durable queue
queue_name = 'info_queue'
channel.queue_declare(queue=queue_name, durable=True)

# Step 4: Bind the queue to the exchange with routing key 'info'
channel.queue_bind(exchange=exchange_name, queue=queue_name, routing_key='info')

print(" [✓] Topology created: exchange 'direct_logs', queue 'info_queue', binding routing key 'info'")

connection.close()
```

Run the setup:

    $ python3 setup.py
    [✓] Topology created: exchange 'direct_logs', queue 'info_queue', binding routing key 'info'

After running the setup, you can verify the topology in the RabbitMQ management UI (see [Installing RabbitMQ](03-rabbitmq-install.md#rabbitmq-management-plugin)):

- Navigate to the **Exchanges** tab to see the `direct_logs` exchange.
- Navigate to the **Queues** tab to see the `info_queue` queue.
- Click on `info_queue` and expand the **Bindings** section to see its binding to `direct_logs` with routing key `info`.

#### Setup Walkthrough

- **Establish a connection** — Connects to RabbitMQ on `localhost:5672`. `pika.Connection` runs its I/O loop on a background thread and provides a thread-safe blocking API. `connection.channel()` opens a communication channel over that connection.

- **Declare the exchange** — Creates a direct exchange named `direct_logs` if it does not already exist.

- **Declare the queue** — Creates a durable queue named `info_queue` if it does not already exist. Messages are held in this queue until a consumer retrieves them. Setting `durable=True` allows the queue to survive broker restarts. Starting with RabbitMQ 4.3, non-durable, non-exclusive classic queues are disabled by default. Durability is covered in detail in [Message Reliability](10-message-reliability.md).

- **Bind the queue** — Associates `info_queue` with the `direct_logs` exchange using the routing key `info`. Through this binding, the queue receives messages published to the `direct_logs` exchange whose routing key is exactly `info`.

    > The AMQP protocol uses `routing_key` as the parameter name in both `queue_bind()` and `basic_publish()`. RabbitMQ tutorials sometimes call the bind-side value a "binding key", but it is the same parameter.

### Consumer

With the topology in place, the consumer connects to the queue and waits for messages.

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
    print(f" [x] Received {body}")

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

- **Define the callback** — The `callback` function is invoked each time a message arrives. Its parameters are:
    - `ch` — The channel instance.
    - `method` — Delivery metadata (delivery tag, exchange, routing key).
    - `properties` — Message properties (headers, priority, content type).
    - `body` — The message payload (bytes).

- **Start consuming** — `basic_consume` registers the callback on `info_queue`. Setting `auto_ack=True` means RabbitMQ considers a message delivered as soon as it sends it to the consumer, without waiting for an acknowledgment. If the consumer fails before processing the message, that message is lost (see [Consumer Acknowledgments](10-message-reliability.md#consumer-acknowledgments)).

- **Keep the script running** — With `pika.Connection`, the I/O loop runs on a background thread and dispatches messages to the callback automatically. `threading.Event().wait()` blocks the main thread until `CTRL+C` is pressed, which triggers `connection.close()` for a graceful shutdown.

### Producer

The producer publishes messages to the exchange with different routing keys.

```python
# producer.py

import pika

# Step 1: Establish a connection to the RabbitMQ server
connection_param = pika.ConnectionParameters('localhost', port=5672)
connection = pika.Connection(connection_param)
channel = connection.channel()

# Step 2: Publish messages with different routing keys
exchange_name = 'direct_logs'
channel.basic_publish(exchange=exchange_name, routing_key='info', body='Info log 1')
channel.basic_publish(exchange=exchange_name, routing_key='info', body='Info log 2')
channel.basic_publish(exchange=exchange_name, routing_key='warning', body='Warning log')
channel.basic_publish(exchange=exchange_name, routing_key='error', body='Error log')

print(" [x] Sent logs to direct exchange")

connection.close()
```

Run the producer:

    $ python3 producer.py
    [x] Sent logs to direct exchange

On the consumer side, only the messages with routing key `info` are received:

    [x] Received b'Info log 1'
    [x] Received b'Info log 2'

The `warning` and `error` messages are not delivered because `info_queue` is only bound with routing key `info`.

#### Producer Walkthrough

- **Publish messages** — Sends four messages to the `direct_logs` exchange, each with a routing key (`info`, `warning`, or `error`). The exchange routes each message to queues whose binding routing key matches the message's routing key exactly.

## Best Practices

> **Note:** If no matching binding exists when a message is published, the message is **unroutable** and is discarded by default. This applies both when no queues are bound to the exchange and when bound queues exist but none of their routing keys match. [Mandatory publishing](10-message-reliability.md#mandatory-publishing) or an [alternate exchange](11-message-recovery.md#alternate-exchange-ae) can be used to handle unroutable messages. Exchanges do not retain messages for future queue bindings.

To reduce the risk of message loss, ensure the required queues and bindings exist before the producer starts publishing. Consumers do not need to be actively running if their queues already exist.

---

[← Previous: Installing RabbitMQ](03-rabbitmq-install.md) | [Next: Topic Exchange →](05-topic-exchange.md)
