# Fanout Exchange

A fanout exchange broadcasts messages to **all bound queues**, ignoring routing keys entirely. Every queue bound to the exchange receives a copy of every message. This makes it the simplest exchange type for one-to-many message distribution.

## How It Works

1. One or more queues are bound to a fanout exchange. No routing key is needed — bindings have no filtering criteria.
2. A producer publishes a message to the exchange. The routing key is ignored.
3. The exchange delivers a copy of the message to every bound queue.

## Fanout Exchange in Action

<img src="../pics/exchange_fanout.png" alt="Fanout exchange routing" width="800">

The diagram above shows a notification system built with a fanout exchange. A single producer publishes a notification, and the exchange delivers a copy to all three bound queues:

- `Slack Queue` — consumed by a Slack integration that posts the notification to a channel.
- `Email Queue` — consumed by an email service that sends the notification as an email.
- `SMS Queue` — consumed by an SMS service that sends the notification as a text message.

The producer does not need to know how many queues exist or what they do — it simply publishes to the exchange, and every bound queue receives the message.

## Use Cases

Fanout exchanges are ideal for broadcast scenarios where multiple independent subscribers need to receive a copy of the same message:

- **Event broadcasting** — When a user registers, a fanout exchange distributes the event to queues for sending a welcome email, logging the event, and updating analytics — all concurrently.

- **Real-time updates** — Live scores, chat messages, or stock price updates can be broadcast to all connected consumers simultaneously.

- **Parallel processing** — A video upload can trigger fanout distribution to queues for thumbnail generation, metadata extraction, and encoding in different formats.

## Exclusive Queues

In previous examples ([direct](04-direct-exchange.md), [topic](05-topic-exchange.md)), each queue was created once during setup and shared a name that multiple scripts referenced. With a fanout exchange, each independent subscriber needs its own queue to receive a separate copy of every message.

For temporary subscriptions — such as live logging or real-time dashboards — a common approach is to use **exclusive, server-named queues**. This is the pattern used in the example below. Fanout exchanges can also use named, durable queues when messages need to be retained while consumers are offline (see [Message Reliability](10-message-reliability.md)).

An exclusive, server-named queue combines two concepts:

- **Server-named** — Passing `queue=''` lets RabbitMQ generate a unique name (e.g., `amq.gen-EFiC_W38piNnUjXkd4a36g`).
- **Exclusive** — Setting `exclusive=True` restricts the queue to the connection that created it and automatically deletes it when that connection closes.

Exclusive queues do not require `durable=True` because they are inherently temporary.

## Example: Notification System

The following example uses [Pika](https://pika.readthedocs.io/) 1.5 or later to build a notification system with a fanout exchange. Because each consumer creates its own exclusive queue, the example is split into two scripts:

1. **Consumer** — Creates an exclusive queue, binds it to the exchange, and listens for messages.
2. **Producer** — Publishes a message to the exchange.

> **Note:** Unlike the [direct](04-direct-exchange.md#setup) and [topic](05-topic-exchange.md#setup) examples, there is no separate setup script. Each consumer declares the exchange and creates its own exclusive queue on startup, since exclusive queues are tied to the consumer's connection.

> **Important:** Start the consumers before running the producer. Each consumer creates its own exclusive queue on startup, so messages published before the queues exist are not delivered. A fanout exchange does not store messages for future subscribers.

<img src="../pics/fanout-order.png" alt="segment" width="800">

### Consumer

Each consumer instance creates its own exclusive queue and binds it to the fanout exchange.

```python
# consumer.py

import threading
import argparse
import pika

# Step 1: Parse command-line arguments for the consumer name
parser = argparse.ArgumentParser(description="RabbitMQ Fanout Consumer")
parser.add_argument("--name", type=str, required=True, help="Name of the consumer")
args = parser.parse_args()
consumer_name = args.name

# Step 2: Establish a connection to the RabbitMQ server
connection_param = pika.ConnectionParameters('localhost', port=5672)
connection = pika.Connection(connection_param)
channel = connection.channel()

# Step 3: Declare a fanout exchange
exchange_name = 'fanout_logs'
channel.exchange_declare(exchange=exchange_name, exchange_type='fanout')

# Step 4: Declare an exclusive queue (auto-named, auto-deleted)
queue = channel.queue_declare(queue='', exclusive=True)
queue_name = queue.method.queue
print(f" [✓] Exclusive queue created: {queue_name}")

# Step 5: Bind the queue to the exchange
channel.queue_bind(exchange=exchange_name, queue=queue_name)

# Step 6: Define the callback function for incoming messages
def callback(ch, method, properties, body):
    print(f" [{consumer_name}] Received: {body.decode()}")

# Step 7: Start consuming messages from the queue
channel.basic_consume(queue=queue_name, on_message_callback=callback, auto_ack=True)

print(f' [{consumer_name}] Waiting for messages. To exit press CTRL+C')
try:
    threading.Event().wait()
except KeyboardInterrupt:
    connection.close()
```

Start two consumers in separate terminals:

    $ python3 consumer.py --name consumer1
    [✓] Exclusive queue created: amq.gen-EFiC_W38piNnUjXkd4a36g
    [consumer1] Waiting for messages. To exit press CTRL+C

    $ python3 consumer.py --name consumer2
    [✓] Exclusive queue created: amq.gen-wKXPjbkfcrYzFOMrG7WT-w
    [consumer2] Waiting for messages. To exit press CTRL+C

Each consumer gets its own uniquely named queue, both bound to the same `fanout_logs` exchange.

#### Consumer Walkthrough

- **Parse arguments** — Accepts a `--name` argument to identify the consumer in output.

- **Declare the exchange** — Creates the `fanout_logs` fanout exchange if it does not already exist. Each consumer declares the exchange to ensure it exists before binding.

- **Declare an exclusive queue** — Passing `queue=''` lets RabbitMQ generate a unique name. Setting `exclusive=True` restricts the queue to this connection and deletes it on disconnect.

- **Bind the queue** — Associates the queue with the `fanout_logs` exchange. No routing key is specified — fanout exchanges ignore routing keys.

- **Start consuming** — Same pattern as previous examples. `auto_ack=True` means messages are acknowledged on delivery (see [Consumer Acknowledgments](10-message-reliability.md#consumer-acknowledgments)). `threading.Event().wait()` keeps the script running.

### Producer

The producer publishes a message to the fanout exchange. The routing key is left empty since the exchange ignores it.

```python
# producer.py

import pika

# Step 1: Establish a connection to the RabbitMQ server
connection_param = pika.ConnectionParameters('localhost', port=5672)
connection = pika.Connection(connection_param)
channel = connection.channel()

# Step 2: Declare a fanout exchange
exchange_name = 'fanout_logs'
channel.exchange_declare(exchange=exchange_name, exchange_type='fanout')

# Step 3: Publish a message (routing key is ignored)
message = 'Hello, I want to broadcast this message'
channel.basic_publish(exchange=exchange_name, routing_key='', body=message)

print(f" [x] Sent: {message}")

connection.close()
```

Run the producer:

    $ python3 producer.py
    [x] Sent: Hello, I want to broadcast this message

Both consumers receive the same message:

    [consumer1] Received: Hello, I want to broadcast this message

    [consumer2] Received: Hello, I want to broadcast this message

#### Producer Walkthrough

- **Declare the exchange** — Ensures the `fanout_logs` exchange exists. Declaring it in both the producer and consumer is safe — RabbitMQ treats it as a no-op if the exchange already exists with the same properties. If the properties differ (e.g., declaring it as `direct` instead of `fanout`), RabbitMQ raises a channel error.

- **Publish a message** — Sends a message to `fanout_logs` with an empty routing key (`routing_key=''`). The fanout exchange ignores the routing key and delivers the message to all bound queues.

---

[← Previous: Topic Exchange](05-topic-exchange.md) | [Next: Headers Exchange →](07-headers-exchange.md)
