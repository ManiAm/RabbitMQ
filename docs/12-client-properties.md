# Client Properties

Client properties are key-value pairs sent by the client to the RabbitMQ server during the connection handshake. They provide metadata about the client — such as its library name, version, and capabilities — and appear in the RabbitMQ management UI and CLI tools.

> **Note:** Client properties are **connection-level** metadata exchanged when a connection is established. They are not attached to individual messages — see [Message Properties](08-message-properties.md) for per-message metadata.

Client properties are sent in the `Connection.StartOk` step of the AMQP handshake:

<img src="../pics/client-handshake.png" alt="AMQP 0-9-1 connection handshake showing client_properties in Connection.StartOk" width="600">

Pika automatically sends a default set of client properties:

| Property | Description |
|---|---|
| `product` | Name of the client library (e.g., `Pika Python Client Library`) |
| `platform` | The underlying platform (e.g., `Python 3.10`) |
| `version` | Version of the client library (e.g., `1.5.2`) |
| `capabilities` | Features the client supports (e.g., `basic.nack`, `publisher_confirms`, `connection.blocked`) |
| `information` | Additional information about the client |

Applications can add custom properties — such as `connection_name` for easier identification in the management UI — or override specific defaults.

## Example

Custom client properties are **merged** with Pika's defaults. Specified keys override existing values or introduce new ones, while unspecified defaults remain unchanged. This means the library's `product`, `version`, and `capabilities` are preserved unless explicitly overridden.

```python
# connect.py

import pika

# Step 1: Define custom client properties
custom_properties = {
    'application': 'OrderService',
    'application_version': '2.1.0',
    'connection_name': 'order-service-consumer'
}

# Step 2: Pass client properties in the connection parameters
connection_param = pika.ConnectionParameters(
    'localhost',
    port=5672,
    client_properties=custom_properties
)

# Step 3: Establish the connection
connection = pika.Connection(connection_param)
channel = connection.channel()

print(f" [✓] Connected as '{custom_properties['connection_name']}'")

# ... use the channel normally ...

connection.close()
```

#### Walkthrough

- **Custom properties** — The `custom_properties` dictionary adds `application`, `application_version`, and `connection_name` to the defaults. The library's own `product`, `version`, and `platform` values are preserved, so both the application and the client library can be identified independently.

- **`client_properties` parameter** — Passed to `pika.ConnectionParameters`. The properties are sent to the broker during the connection handshake, before any channel operations.

## Verifying Client Properties

While a client is connected, you can inspect its properties using the RabbitMQ CLI:

```
$ rabbitmqctl list_connections name client_properties
```

Or through the **RabbitMQ Management UI** → **Connections** → select a connection → **Client properties**.

---

[← Previous: Message Recovery](11-message-recovery.md) | [Next: Accumulating Backlog →](13-accumulating-backlog.md)
