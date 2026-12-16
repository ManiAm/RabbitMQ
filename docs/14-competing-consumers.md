# Competing Consumers

Multiple consumers can process messages from the **same queue** in parallel. By default, RabbitMQ distributes messages among consumers in **round-robin** — each delivery is assigned to a single consumer rather than broadcast to all. This is called the **competing consumers** pattern. This pattern increases throughput by spreading the workload and improves resilience — if one consumer fails, the others continue processing.

<img src="../pics/competing_consumers.png" alt="Competing consumers pattern" width="700">

## Round-Robin with Auto-Ack

With [automatic acknowledgment](10-message-reliability.md#1-automatic-acknowledgment), RabbitMQ dispatches messages evenly across consumers without considering how fast each one processes them. Consider a producer that publishes a message every 5 seconds, with two consumers:

- **Consumer A:** Takes **15 seconds** to process each message.
- **Consumer B:** Takes **2 seconds** to process each message.

RabbitMQ alternates messages between them regardless of speed. Consumer A falls behind and accumulates a [backlog](13-accumulating-backlog.md), while Consumer B sits idle most of the time.

<img src="../pics/competing-rr.png" alt="Uneven load distribution with auto-ack" width="550">

> **Note:** When multiple consumers process messages in parallel, their completion order is not guaranteed to match the original publishing order. A later message may finish processing before an earlier one.

## Fair Dispatch with Prefetch

To distribute work more fairly, use [manual acknowledgment](10-message-reliability.md#2-manual-acknowledgment) with a **prefetch limit**. Setting `prefetch_count=1` tells RabbitMQ to deliver at most one unacknowledged message per consumer at a time. Consumers that have reached their prefetch limit are skipped until they acknowledge.

**setup.py** — Declare the queue:

```python
import pika

connection_param = pika.ConnectionParameters('localhost', port=5672)
connection = pika.Connection(connection_param)
channel = connection.channel()

channel.queue_declare(queue='tasks', durable=True)

print(" [✓] Queue 'tasks' declared")
connection.close()
```

**producer.py** — Publish messages to the queue:

```python
import pika
import time

connection_param = pika.ConnectionParameters('localhost', port=5672)
connection = pika.Connection(connection_param)
channel = connection.channel()

for i in range(10):
    body = f'Task #{i + 1}'
    channel.basic_publish(
        exchange='',
        routing_key='tasks',
        body=body,
        properties=pika.BasicProperties(delivery_mode=2)
    )
    print(f" [x] Sent: {body}")
    time.sleep(5)

connection.close()
```

**consumer.py** — Process messages with fair dispatch:

```python
import threading
import pika
import time

connection_param = pika.ConnectionParameters('localhost', port=5672)
connection = pika.Connection(connection_param)
channel = connection.channel()

# Deliver one message at a time per consumer
channel.basic_qos(prefetch_count=1)

def on_message(ch, method, properties, body):
    print(f" [x] Processing: {body.decode()}")
    time.sleep(2)  # simulate work (adjust to compare fast vs slow consumers)
    ch.basic_ack(delivery_tag=method.delivery_tag)
    print(f" [✓] Done: {body.decode()}")

channel.basic_consume(queue='tasks', on_message_callback=on_message)

print(' [*] Waiting for messages...')
threading.Event().wait()
```

RabbitMQ waits for each consumer to acknowledge before sending it another message. Consumer A handles one message every 15 seconds, while Consumer B finishes in 2 seconds and immediately receives the next available message. The workload naturally shifts toward the faster consumer.

To create competing consumers, run multiple instances of `consumer.py` against the same queue.

> **Note:** If a consumer disconnects before acknowledging, RabbitMQ redelivers the message to another available consumer (see [Manual Acknowledgment](10-message-reliability.md#2-manual-acknowledgment)).

---

[← Previous: Accumulating Backlog](13-accumulating-backlog.md) | [Next: Exchange-to-Exchange (E2E) Binding →](15-exchange-to-exchange-binding.md)
