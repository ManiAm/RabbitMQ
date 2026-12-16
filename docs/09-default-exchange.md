# Default Exchange

The default exchange is a **nameless direct exchange** that exists in every RabbitMQ virtual host. Every queue is automatically bound to it using the queue's name as the routing key, so a producer can address any queue by name without declaring an exchange or creating a binding.

## How It Works

1. A queue is declared (the automatic binding happens immediately).
2. A producer publishes a message with `exchange=''` and `routing_key='<queue_name>'`.
3. The default exchange routes the message to the queue whose name matches the routing key exactly.

> **Note:** Although publishing with `exchange=''` feels like sending "directly to a queue," the message still routes through the default exchange. Unlike a regular [direct exchange](04-direct-exchange.md), the default exchange is pre-declared and does not allow manual binding or unbinding — the automatic bindings are managed entirely by RabbitMQ.

<img src="../pics/exchange-default.png" alt="segment" width="700">

## Example: Work Queue

The following example uses [Pika](https://pika.readthedocs.io/) 1.5 or later to publish and consume messages through the default exchange. Since no exchange or binding is needed, the example is split into three scripts with a minimal setup:

1. **Setup** — Declares the queue.
2. **Producer** — Publishes messages to the queue.
3. **Consumer** — Listens for messages from the queue.

### Setup

```python
# setup.py

import pika

# Step 1: Establish a connection to the RabbitMQ server
connection_param = pika.ConnectionParameters('localhost', port=5672)
connection = pika.Connection(connection_param)
channel = connection.channel()

# Step 2: Declare a durable queue
queue_name = 'tasks'
channel.queue_declare(queue=queue_name, durable=True)

print(f" [✓] Queue '{queue_name}' declared (auto-bound to the default exchange)")

connection.close()
```

Run the setup:

    $ python3 setup.py
    [✓] Queue 'tasks' declared (auto-bound to the default exchange)

#### Setup Walkthrough

- **Declare the queue** — Creates a durable queue named `tasks`. Starting with RabbitMQ 4.3, non-durable, non-exclusive classic queues are disabled by default (see [Message Reliability](10-message-reliability.md)). No `exchange_declare` or `queue_bind` is needed — the default exchange is built-in, and the queue is automatically bound to it using its name as the routing key. Note that a durable queue survives broker restarts, but messages must also be marked as persistent (`delivery_mode=2`) to be recovered — this is covered in the [next chapter](10-message-reliability.md).

### Producer

```python
# producer.py

import pika

# Step 1: Establish a connection to the RabbitMQ server
connection_param = pika.ConnectionParameters('localhost', port=5672)
connection = pika.Connection(connection_param)
channel = connection.channel()

# Step 2: Publish messages to the queue via the default exchange
queue_name = 'tasks'
for i in range(1, 4):
    message = f'Task {i}'
    channel.basic_publish(exchange='', routing_key=queue_name, body=message)
    print(f" [x] Sent: {message}")

connection.close()
```

Run the producer:

    $ python3 producer.py
    [x] Sent: Task 1
    [x] Sent: Task 2
    [x] Sent: Task 3

#### Producer Walkthrough

- **Publish via the default exchange** — `exchange=''` targets the default exchange. `routing_key='tasks'` tells the exchange to route the message to the queue named `tasks`. This is the same pattern used in the [quorum queue](20-quorum-queues.md#producer) and [stream](21-streams.md#producer) examples.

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
    print(f" [x] Received: {body.decode()}")

# Step 3: Start consuming messages from the queue
channel.basic_consume(queue='tasks', on_message_callback=callback, auto_ack=True)

print(' [*] Waiting for messages. To exit press CTRL+C')
try:
    threading.Event().wait()
except KeyboardInterrupt:
    connection.close()
```

Run the consumer:

    $ python3 consumer.py
    [*] Waiting for messages. To exit press CTRL+C
    [x] Received: Task 1
    [x] Received: Task 2
    [x] Received: Task 3

#### Consumer Walkthrough

- **Consume from the queue** — The consumer connects directly to the `tasks` queue. It does not need to know which exchange delivered the messages. `auto_ack=True` means messages are acknowledged on delivery (see [Consumer Acknowledgments](10-message-reliability.md#consumer-acknowledgments)). `threading.Event().wait()` keeps the script running.

---

[← Previous: Message Properties](08-message-properties.md) | [Next: Message Reliability →](10-message-reliability.md)
