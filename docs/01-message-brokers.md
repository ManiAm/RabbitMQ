# Message Brokers

A **message broker** is software that sits between applications and manages the delivery of messages from one to another. Instead of communicating directly, a **producer** (sender) sends a message to the broker, and the broker delivers it to the appropriate **consumer** (receiver). This means producers and consumers do not need to know about each other — they only need to interact with the broker.

<img src="../pics/msg-broker.png" alt="Message broker overview" width="700">

Communication through a broker is typically **asynchronous**: the producer sends a message and moves on without waiting for the consumer to process it. When the broker supports queuing or message retention, it can hold messages until consumers are ready, so producers and consumers do not even need to be online at the same time.

## How It Works

A **message** is the unit of data that passes through the broker from a producer to a consumer.

The broker handles each message in four steps:

1. **Receives** the message from a producer.
2. **Routes** it to the appropriate destination — such as a queue or topic — based on configured rules.
3. **Stores** it until the consumer is ready to receive it.
4. **Delivers** it to the consumer.

To ensure reliable delivery, brokers can use **acknowledgments** (the consumer confirms it processed the message), **redelivery** (the broker resends a message if no acknowledgment is received), and **dead-letter queues** (a separate queue for messages that repeatedly fail delivery).

Messages can have different durability levels:

- **Transient** — not guaranteed to survive a broker restart or failure.
- **Persistent** — stored durably to survive broker restarts. Reliable persistence typically requires specific broker configuration.

## Messaging Patterns

Before looking at individual brokers, it is important to understand the fundamental messaging patterns they support. These patterns are not mutually exclusive — a single broker can support multiple patterns.

<img src="../pics/messaging_patterns.png" alt="Messaging patterns overview" width="700">

- **Point-to-Point** — A producer sends a message to a **queue**. When multiple consumers share the same queue, each message is assigned to one consumer at a time, distributing the workload. If processing fails or acknowledgment is not received, the message may be redelivered to the same or another consumer. Example: background task processing.

- **Publish/Subscribe** — A producer publishes a message to a **topic**, and the broker delivers a copy to every subscription that matches that topic. If each consumer has its own subscription, they all receive the message independently. If multiple consumers share a single subscription, only one of them receives each message, distributing the workload. Example: network telemetry distribution.

    <img src="../pics/subscription-types.png" alt="Subscription types in publish/subscribe" width="550">

- **Request/Reply** — A producer sends a request message through the broker, and a consumer processes it and sends a response message back. A reply destination and correlation identifier are commonly used to associate the response with its original request. The producer may wait synchronously or handle the response asynchronously. Example: inter-service communication.

- **Event Streaming** — A producer writes events to a **stream or event log**, where they are retained for consumers to read independently and replay while the events remain available. Unlike traditional message queues, consuming an event does not normally remove it from the log. Events are removed according to configured retention or cleanup policies. Example: network event analytics.

> **Note:** The terms "producer" and "consumer" are generic. Each pattern uses more specific names: sender/receiver (point-to-point), publisher/subscriber (pub/sub), and requester/responder (request/reply).

## Message Delivery Semantics

Delivery semantics define the guarantees a broker provides about how many times a message is delivered:

| Delivery Semantic  | Meaning                                         | Message Loss Possible? | Duplicates Possible?               |
|--------------------|-------------------------------------------------|------------------------|------------------------------------|
| **At-Most-Once**   | Zero or one delivery                            | Yes                    | No                                 |
| **At-Least-Once**  | One or more deliveries                          | No\*                   | Yes                                |
| **Exactly-Once**   | Exactly one delivery within a guaranteed scope  | No\*                   | No\*                               |

\* Subject to the system's supported failure model, configuration, retention policies, and delivery guarantee scope.

<img src="../pics/msg-delivery.png" alt="Message delivery semantics" width="500">

> **Note:** Exactly-once delivery does not necessarily guarantee exactly-once application processing. Consumers may still need idempotency or transactional mechanisms to prevent duplicate side effects.

## Popular Message Brokers

The following table compares commonly used message brokers. They fall into several broad categories:

| Category                           | Examples                      | Primary Purpose                                |
|------------------------------------|-------------------------------|------------------------------------------------|
| **General-purpose brokers**        | RabbitMQ, ActiveMQ, Artemis   | Message routing and queuing                    |
| **Distributed messaging systems**  | NATS                          | Low-latency distributed communication          |
| **MQTT brokers**                   | Mosquitto, HiveMQ, VerneMQ    | IoT messaging                                  |
| **Event streaming platforms**      | Kafka, Apache Pulsar          | Durable event storage, consumption, and replay |

> **Note:** These categories overlap. For example, RabbitMQ supports streams, NATS supports JetStream for persistence and replay, and Pulsar supports traditional messaging patterns.

### Broker Comparison

The following table provides a side-by-side comparison of commonly used brokers across licensing, protocol support, persistence, and typical use cases.

| Feature              | ActiveMQ Classic                   | RabbitMQ                                              | Mosquitto            | NATS                             | HiveMQ                                | VerneMQ                                               | Apache Artemis                       |
|----------------------|------------------------------------|-------------------------------------------------------|----------------------|----------------------------------|----------------------------------------|-------------------------------------------------------|--------------------------------------|
| **Year Introduced**  | 2004                               | 2007                                                  | 2009                 | 2011                             | 2012                                   | 2014                                                  | 2015                                 |
| **License**          | Apache 2.0                         | MPL 2.0                                               | EPL 2.0 / EDL 1.0   | Apache 2.0                       | Apache 2.0 (CE), commercial editions   | Apache 2.0 (source); commercial distribution licensing | Apache 2.0                           |
| **Protocols**        | OpenWire, AMQP, MQTT, STOMP        | AMQP 0-9-1, AMQP 1.0, MQTT, STOMP, RabbitMQ Stream Protocol | MQTT                 | NATS, MQTT 3.1.1                 | MQTT                                   | MQTT                                                  | Core, AMQP, MQTT, STOMP, OpenWire    |
| **Persistence**      | Yes                                | Yes                                                   | Optional             | Optional via JetStream           | Yes                                    | Yes                                                   | Yes                                  |
| **Best For**         | Enterprise messaging               | Task queues, messaging, pub/sub                       | Lightweight IoT messaging | Microservices, distributed systems | Enterprise IoT                       | Distributed IoT messaging                             | Enterprise messaging                 |

> **Note:** Apache Apollo is deprecated and no longer maintained. Apache ActiveMQ Classic and Apache Artemis are recommended alternatives. Apache Artemis (formerly ActiveMQ Artemis) became a separate Apache top-level project in November 2025.

## Wire Protocols

A **wire protocol** defines how messages are encoded and exchanged over the network between clients and brokers. This section focuses on the general-purpose protocols commonly used with message brokers.

<img src="../pics/msg-wiring-protocol.png" alt="Wire protocols overview" width="500">

### MQTT

A lightweight publish/subscribe wire protocol optimized for low-bandwidth and high-latency networks. Its payload format is independent of the application data format.

MQTT defines three QoS levels:

| QoS Level | Delivery Semantics |
|-----------|--------------------|
| **0**     | At-most-once       |
| **1**     | At-least-once      |
| **2**     | Exactly-once       |

These guarantees apply to the relevant MQTT protocol exchange, not necessarily to end-to-end application processing.

It is commonly used in IoT devices, embedded systems, and mobile applications where power and bandwidth are constrained.

### AMQP (Advanced Message Queuing Protocol)

An open-standard wire protocol for message-oriented middleware. It supports transactional messaging, message durability, and reliable delivery mechanisms.

It is important to distinguish two major versions:

| Feature                | AMQP 0-9-1                              | AMQP 1.0                                     |
|------------------------|-----------------------------------------|----------------------------------------------|
| **Messaging model**    | Exchanges, queues, and bindings         | Nodes and links                              |
| **Broker architecture**| Prescribes routing and queuing concepts | Does not prescribe a particular architecture |
| **Wire compatibility** | Not compatible with AMQP 1.0            | Not compatible with AMQP 0-9-1               |
| **Example brokers**    | RabbitMQ                                | RabbitMQ, ActiveMQ, Artemis                  |

> **Note:** Despite their similar names, AMQP 0-9-1 and AMQP 1.0 are substantially different wire protocols. AMQP 1.0 became an OASIS standard in October 2012.

### STOMP (Simple Text-Oriented Messaging Protocol)

A simple, text-based wire protocol for communication between clients and brokers. It is commonly used in web applications and real-time systems that communicate over WebSockets.

STOMP supports:

- Both text and binary message bodies.
- Persistent connections and subscriptions (stateful).
- ACK and NACK frames for message acknowledgment (NACK was introduced in STOMP 1.1).
- Transactions.
- Both point-to-point and publish/subscribe messaging (depending on the broker's destination semantics).

> **Note:** STOMP itself does not guarantee durable subscriptions or persistent messages. These capabilities depend on the broker implementation.

### Wire Protocol Comparison

| Feature            | MQTT                                     | AMQP                                             | STOMP                                     |
|--------------------|------------------------------------------|---------------------------------------------------|-------------------------------------------|
| **Messaging Model**| Topic-based pub/sub                      | Version-dependent                                 | Broker-defined destinations               |
| **Message Format** | Binary frames, arbitrary payload         | Structured binary frames                          | Text-based frames, text or binary body    |
| **Transport**      | TCP, WebSockets                          | TCP; WebSocket supported by some implementations  | TCP, WebSockets                           |
| **State**          | Stateful                                 | Stateful                                          | Stateful                                  |
| **Overhead**       | Lightweight                              | Feature-rich                                      | Lightweight                               |
| **Reliability**    | QoS 0, 1, 2                             | Acknowledgments/settlements, durable delivery     | Acknowledgments, transactions             |
| **Security**       | TLS, authentication                      | TLS, SASL                                         | TLS, authentication                       |
| **Broker Examples**| Mosquitto, HiveMQ, VerneMQ, RabbitMQ    | RabbitMQ, ActiveMQ, Artemis                       | RabbitMQ, ActiveMQ, Artemis               |
| **Designed For**   | Lightweight messaging and IoT            | Interoperable, reliable messaging                 | Simple, language-independent messaging    |

## Messaging API

A **messaging API** defines how applications interact with a messaging system programmatically. Unlike a wire protocol, it does not specify how messages are exchanged over the network — that is determined by the underlying provider.

### JMS (Java Message Service)

JMS (now known as **Jakarta Messaging**) is a standard **Java API** for messaging. It defines the application-facing interface, while the underlying provider determines the wire protocol used over the network.

<img src="../pics/JMS.png" alt="JMS architecture" width="400">

It is commonly used in enterprise systems and Java-oriented middleware. For example, RabbitMQ provides a JMS client implementation on top of its Java client library, although some JMS features have implementation limitations.

| Feature              | JMS (Jakarta Messaging)                                    |
|----------------------|------------------------------------------------------------|
| **Type**             | Java API (not a wire protocol)                             |
| **Messaging Model**  | Queues (point-to-point), topics (pub/sub)                  |
| **Message Types**    | Text, bytes, object, map, stream                           |
| **Transport**        | Provider-dependent                                         |
| **Reliability**      | Acknowledgments, persistent delivery, transactions         |
| **Security**         | Provider-dependent                                         |
| **Provider Examples**| ActiveMQ, Artemis, IBM MQ, RabbitMQ (via JMS client)       |

## Concepts Summary

| Concept              | Purpose                                                                   |
|----------------------|---------------------------------------------------------------------------|
| **Message Broker**   | Receives, routes, stores, and delivers messages                           |
| **Wire Protocol**    | Defines how messaging participants communicate over a network             |
| **Messaging API**    | Defines how applications interact with messaging systems programmatically |

<img src="../pics/msg-stack.png" alt="segment" width="550">

---

[Next: RabbitMQ →](02-introduction.md)
