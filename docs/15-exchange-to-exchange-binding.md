# Exchange-to-Exchange (E2E) Binding

In previous chapters, queues are bound to exchanges. RabbitMQ also allows **exchanges to be bound to other exchanges** — a RabbitMQ-specific extension to AMQP 0-9-1. When a message is published to the source exchange and matches the E2E binding criteria, it is routed through the destination exchange according to that exchange's own routing rules.

This enables multi-stage routing — for example, a direct exchange can filter messages by routing key and route matching messages through a fanout exchange that broadcasts them to multiple queues. RabbitMQ resolves this as a single routing operation rather than republishing the message at each exchange.

## Example

A `source` direct exchange forwards messages with routing key `important` to a `downstream` fanout exchange, which broadcasts them to two queues:

<img src="../pics/e2e-example.png" alt="segment" width="750">

**setup.py** — Create the E2E topology:

```python
import pika

connection_param = pika.ConnectionParameters('localhost', port=5672)
connection = pika.Connection(connection_param)
channel = connection.channel()

# Source exchange: routes by routing key
channel.exchange_declare(exchange='source', exchange_type='direct')

# Destination exchange: broadcasts to all bound queues
channel.exchange_declare(exchange='downstream', exchange_type='fanout')

# Bind downstream to source — messages with key 'important' flow through
channel.exchange_bind(
    destination='downstream',
    source='source',
    routing_key='important'
)

# Declare queues and bind them to the downstream fanout exchange
channel.queue_declare(queue='audit_queue', durable=True)
channel.queue_declare(queue='analytics_queue', durable=True)
channel.queue_bind(queue='audit_queue', exchange='downstream')
channel.queue_bind(queue='analytics_queue', exchange='downstream')

print(" [✓] E2E topology created")
connection.close()
```

**producer.py** — Publish messages to the source exchange:

```python
import pika

connection_param = pika.ConnectionParameters('localhost', port=5672)
connection = pika.Connection(connection_param)
channel = connection.channel()

# This message matches the E2E binding key — it reaches both queues
channel.basic_publish(
    exchange='source',
    routing_key='important',
    body='Order #1234 processed'
)
print(" [x] Sent 'important' message")

# This message does NOT match — it is not forwarded to downstream
channel.basic_publish(
    exchange='source',
    routing_key='debug',
    body='Debug info'
)
print(" [x] Sent 'debug' message (not forwarded)")

connection.close()
```

**consumer.py** — Consume from one of the downstream queues:

```python
import threading
import pika

connection_param = pika.ConnectionParameters('localhost', port=5672)
connection = pika.Connection(connection_param)
channel = connection.channel()

def on_message(ch, method, properties, body):
    # method.exchange is 'source' (the original publishing exchange, not 'downstream')
    print(f" [x] {method.routing_key}: {body.decode()} (from {method.exchange})")
    ch.basic_ack(delivery_tag=method.delivery_tag)

channel.basic_consume(queue='audit_queue', on_message_callback=on_message)

print(' [*] Waiting for messages on audit_queue...')
threading.Event().wait()
```

Running the producer sends two messages to the `source` exchange. Only the message with routing key `important` matches the E2E binding, so only `"Order #1234 processed"` reaches `audit_queue` and `analytics_queue`. The `debug` message has no matching binding and is silently discarded (unless [mandatory publishing](10-message-reliability.md#mandatory-publishing) or an [alternate exchange](11-message-recovery.md#alternate-exchange-ae) is configured).

> **Note:** The `exchange_bind` method follows the same pattern as `queue_bind` — the `destination` receives messages from the `source`. Exchanges can be chained through multiple levels. RabbitMQ detects routing cycles (preventing infinite loops) and eliminates duplicates (a queue receives only one copy even if multiple paths lead to it). Keep the topology simple to avoid routing that is difficult to debug.

<img src="../pics/e2e-loop.png" alt="segment" width="700">

---

[← Previous: Competing Consumers](14-competing-consumers.md) | [Next: Consistent Hashing Exchange →](16-consistent-hashing-exchange.md)
