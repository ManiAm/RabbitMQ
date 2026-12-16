# Message Properties

An AMQP 0-9-1 message can carry a set of optional **properties** — metadata that travels alongside the message body. Some properties control how the broker handles the message, such as persistence, priority, and expiration. Others provide information to consumers, such as the content format, message identifier, and application-specific metadata. Producers set these properties when publishing a message using `pika.BasicProperties`.

## Property Reference

The table below lists the standard AMQP 0-9-1 message properties, grouped by purpose.

### Delivery

| Property | Description |
|---|---|
| `delivery_mode` | `1` = non-persistent (transient), `2` = persistent. Persistent messages survive broker restarts when sent to a [durable queue](10-message-reliability.md). Non-persistent messages may also be written to disk but are not recovered after a restart. [Quorum queues](20-quorum-queues.md) persist all messages regardless of this setting. |
| `priority` | Message priority (0–255). Higher values indicate higher priority. Actual behavior depends on the queue type and configuration — classic queues require `x-max-priority` to be set, and [quorum queues](20-quorum-queues.md) have their own priority model. |
| `expiration` | [Time-to-live (TTL)](13-accumulating-backlog.md#set-message-ttl) in milliseconds, as a string (e.g., `'60000'`). If the message expires while waiting in a queue, it becomes ineligible for delivery and is discarded or [dead-lettered](11-message-recovery.md), depending on the queue configuration. |

### Content

| Property | Description |
|---|---|
| `content_type` | The format of the message body (e.g., `application/json`, `text/plain`, `application/xml`). Helps consumers parse the payload correctly. |
| `content_encoding` | The encoding applied to the body (e.g., `gzip`, `utf-8`). Helps consumers decode compressed or encoded payloads. |

### Identification

| Property | Description |
|---|---|
| `message_id` | An application-assigned identifier for the message. RabbitMQ does not generate or enforce uniqueness. Useful for tracking, logging, or application-level deduplication. |
| `correlation_id` | Links a response to its original request. Used in RPC (Remote Procedure Call) patterns — the client sets a `correlation_id` on the request, and the server copies it to the response so the client can match them. |
| `reply_to` | The name of the queue where a response should be sent. Used together with `correlation_id` in RPC patterns. |
| `timestamp` | An application-supplied Unix timestamp (in seconds), typically representing when the message was created. RabbitMQ does not set this automatically. Useful for tracking message age. |
| `type` | Describes the purpose of the message (e.g., `order.created`, `invoice.paid`). Helps consumers distinguish between different message types in the same queue. |

### Application

| Property | Description |
|---|---|
| `app_id` | Identifies the application that published the message. Helpful in multi-application environments. |
| `user_id` | Identifies the user who published the message. If provided, RabbitMQ validates that the value matches the connection's authenticated username (unless the user has impersonation privileges). |
| `headers` | A flexible key-value map for custom metadata. Used by the [headers exchange](07-headers-exchange.md) for routing, and by applications for any additional context not covered by the standard properties. |

> **Note:** Pika also exposes a `cluster_id` property. This is a reserved legacy field from the AMQP specification and should be left unset.

## Example: Publishing with Message Properties

The following example uses [Pika](https://pika.readthedocs.io/) 1.5 or later to demonstrate how message properties are attached to a message and accessed by a consumer. The producer sets `correlation_id`, `reply_to`, `content_type`, and `app_id`.

The example is split into three scripts:

1. **Setup** — Creates the exchange, queue, and binding.
2. **Consumer** — Listens for messages and prints their properties.
3. **Producer** — Publishes a message with `correlation_id` and `reply_to`.

### Setup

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

# Step 4: Bind the queue to the exchange
channel.queue_bind(exchange=exchange_name, queue=queue_name, routing_key='info')

print(" [✓] Topology created: exchange 'direct_logs', queue 'info_queue', binding routing key 'info'")

connection.close()
```

Run the setup:

    $ python3 setup.py
    [✓] Topology created: exchange 'direct_logs', queue 'info_queue', binding routing key 'info'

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
    print(f"     correlation_id: {properties.correlation_id}")
    print(f"     reply_to:       {properties.reply_to}")
    print(f"     content_type:   {properties.content_type}")
    print(f"     app_id:         {properties.app_id}")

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

### Producer

```python
# producer.py

import uuid
import pika

# Step 1: Establish a connection to the RabbitMQ server
connection_param = pika.ConnectionParameters('localhost', port=5672)
connection = pika.Connection(connection_param)
channel = connection.channel()

# Step 2: Create message properties
msg_properties = pika.BasicProperties(
    correlation_id=str(uuid.uuid4()),
    reply_to='reply_queue',
    content_type='text/plain',
    app_id='order-service'
)

# Step 3: Publish a message with properties
exchange_name = 'direct_logs'
message = 'Order #1234 created'
channel.basic_publish(
    exchange=exchange_name,
    routing_key='info',
    body=message,
    properties=msg_properties
)

print(f" [x] Sent: {message}")
print(f"     correlation_id: {msg_properties.correlation_id}")

connection.close()
```

Run the producer:

    $ python3 producer.py
    [x] Sent: Order #1234 created
         correlation_id: 3f8a2b1c-7d4e-4f9a-b2c1-8e5f6a7d9c0b

On the consumer side:

    [x] Received: Order #1234 created
         correlation_id: 3f8a2b1c-7d4e-4f9a-b2c1-8e5f6a7d9c0b
         reply_to:       reply_queue
         content_type:   text/plain
         app_id:         order-service

#### Producer Walkthrough

- **Create message properties** — `pika.BasicProperties` accepts any combination of the properties listed above. This example sets four:
    - `correlation_id` — A UUID that uniquely identifies this message. In an RPC pattern, a response service would copy this value to its reply so the sender can match the response.
    - `reply_to` — The queue where a response should be sent. The queue does not need to exist for this demonstration since no response is published.
    - `content_type` — Indicates the message body is plain text.
    - `app_id` — Identifies the publishing application.

- **Publish with properties** — The `properties` parameter of `basic_publish` attaches the metadata to the message. The consumer receives these properties in the `properties` argument of its callback.

#### Consumer Walkthrough

- **Access properties** — The callback's `properties` parameter is a `pika.BasicProperties` object. Each property is accessed as an attribute (e.g., `properties.correlation_id`, `properties.reply_to`). Properties absent from the message are `None`.

---

[← Previous: Headers Exchange](07-headers-exchange.md) | [Next: Default Exchange →](09-default-exchange.md)
