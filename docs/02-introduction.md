# RabbitMQ

Now that we have covered what message brokers are and the protocols they use, this section introduces **RabbitMQ** — one of the most widely adopted open-source message brokers.

RabbitMQ is written primarily in **Erlang**, a language designed for building reliable, fault-tolerant, and distributed systems. At its core, RabbitMQ sits between applications and handles the delivery of messages from one to another — producers send messages to the broker, and consumers receive them, without either side needing to know about the other.

The sections below start with RabbitMQ's core concepts, then cover how to install and run it.

## Messaging Protocols

RabbitMQ supports multiple messaging protocols, either natively or through plugins.

| Protocol                      | Support                   | Description                                           |
|-------------------------------|---------------------------|-------------------------------------------------------|
| **AMQP 0-9-1**                | Native                    | Traditional RabbitMQ messaging protocol               |
| **AMQP 1.0**                  | Native since RabbitMQ 4.0 | Standardized messaging protocol recommended for new applications |
| **MQTT**                      | Plugin                    | Lightweight publish/subscribe messaging               |
| **STOMP**                     | Plugin                    | Simple, text-based messaging protocol                 |
| **RabbitMQ Stream Protocol**  | Plugin                    | High-throughput event streaming and replay            |

> **Note:** AMQP 0-9-1 and AMQP 1.0 are wire-incompatible — they are not versions of the same protocol.

RabbitMQ 4.x supports both AMQP 0-9-1 and AMQP 1.0 on the same TCP port (5672) by default. When a client connects, it sends a protocol header, and the server uses it to determine which protocol to speak. In practice, the protocol is chosen by the client library your application uses. All the client libraries referenced in this documentation use AMQP 0-9-1, so the following sections focus on that protocol's messaging model — exchanges, queues, bindings, and routing keys.

## RabbitMQ Core Concepts

<img src="../pics/rabbitmq-new.png" alt="RabbitMQ core concepts" width="850">

As introduced in the [previous section](01-message-brokers.md), a **producer** sends messages and a **consumer** receives them. In RabbitMQ, neither side communicates directly with the other — both connect to the broker, and the broker handles routing and delivery.

Each **message** consists of two parts: a **payload** (body), which contains the actual data (a JSON document, a binary blob, plain text, etc.), and **metadata** — a set of message properties and application-defined headers (such as content type, delivery mode, and message ID). When publishing a message, the producer also specifies **routing information**, including the target exchange name and a routing key.

To talk to RabbitMQ, an application first opens a **connection** — a TCP link to the broker, optionally secured with TLS. Rather than opening a separate TCP connection for every operation, applications create **channels** — lightweight logical paths multiplexed over a single connection. Most day-to-day work (publishing, consuming, declaring queues) happens through channels.

Once connected, messages flow through several RabbitMQ-specific components:

- **Queue**: A buffer that holds messages until they are delivered to consumers. Queues generally follow the **FIFO** (First In, First Out) principle. However, message priorities, redelivery, and concurrent consumption can affect the delivery or processing order.

- **Exchange**: A routing component that receives messages from producers and routes them to zero or more queues, streams, or other exchanges based on its type and routing rules. In AMQP 0-9-1, a producer publishes messages to an exchange rather than directly to a queue — the producer does not need to know the destination queues.

- **Binding**: A rule that links an exchange to a queue, stream, or another exchange. Each binding can include a **routing key** that the exchange evaluates against the message's routing key to decide whether to route the message to that destination.

    > **Note:** The AMQP protocol uses the same parameter name (`routing-key`) for both the binding and the message. RabbitMQ tutorials sometimes use the term "binding key" to refer to the binding's routing key, but they are the same parameter in the protocol.

- **Virtual Host (vhost)**: A logical namespace within RabbitMQ that isolates exchanges, queues, bindings, and permissions. Virtual hosts allow multiple independent messaging environments to coexist on the same server.

## Queue Types

| Queue Type        | Description                                              | Typical Use Case                                   |
|-------------------|----------------------------------------------------------|----------------------------------------------------|
| **Classic Queue** | Traditional, non-replicated queue                        | Messaging where queue replication is not required  |
| **Quorum Queue**  | Durable, replicated queue using Raft consensus           | Highly available and reliable messaging            |
| **Stream**        | Durable, replicated, append-only message log             | Event streaming, high-throughput messaging, and replay |

Unlike classic and quorum queues — where messages are removed after successful acknowledgment (or upon delivery in automatic acknowledgment mode) — streams use non-destructive consumption. Messages remain in the stream until removed according to a configured retention policy, such as maximum age or storage size. This allows multiple consumers to read the same messages independently and replay previously retained messages.

> **Note:** Streams can be accessed through AMQP 0-9-1 and AMQP 1.0, not only the RabbitMQ Stream Protocol.


## Exchange Types

RabbitMQ supports four standard AMQP 0-9-1 exchange types, each with a different routing mechanism:

| **Type**                              | **Routing Mechanism**                                                                | **Use Case**                                                 |
|---------------------------------------|--------------------------------------------------------------------------------------|--------------------------------------------------------------|
| **[Direct](04-direct-exchange.md)**   | Routes messages whose routing key **exactly matches the binding's routing key**.      | Selective routing, task distribution.                        |
| **[Topic](05-topic-exchange.md)**     | Routes messages whose routing key **matches a pattern** specified in the binding.    | Selective event distribution, logging systems.               |
| **[Fanout](06-fanout-exchange.md)**   | Broadcasts messages to **all bound queues**, ignoring routing keys.                  | Event broadcasting, pub/sub systems.                         |
| **[Headers](07-headers-exchange.md)** | Routes based on **message header matching** instead of routing keys.                 | Metadata-based routing.                                      |

<img src="../pics/exchange.png" alt="Exchange types overview" width="650">

RabbitMQ also provides additional exchange types, either built into the broker or available through plugins:

- **Local Random Exchange** (`x-local-random`): Routes a message to a randomly selected bound queue on the same node. Built in since RabbitMQ 4.0.
- **Consistent Hashing Exchange** (`x-consistent-hash`): Distributes messages across bound queues using consistent hashing, supporting weighted distribution.
- **Modulus Hash Exchange** (`x-modulus-hash`): Partitions messages across bound queues using a hash of the routing key and a modulo operation.

RabbitMQ also provides plugins and mechanisms that extend its messaging infrastructure:

- **Sharding Plugin**: Partitions a logical queue into multiple physical queues across cluster nodes to increase parallelism.
- **Federation Plugin**: Transfers messages asynchronously between exchanges or queues across independent RabbitMQ brokers or clusters.

---

[← Previous: Message Brokers](01-message-brokers.md) | [Next: Installing RabbitMQ →](03-rabbitmq-install.md)
