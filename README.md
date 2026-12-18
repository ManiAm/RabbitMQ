# RabbitMQ

A walkthrough of message brokers and RabbitMQ — how producers, exchanges, and queues move messages, how delivery stays reliable, and how a cluster is formed and behaves.

## Foundations

| # | Topic | Description |
| --- | --- | --- |
| 01 | [Message Brokers](docs/01-message-brokers.md) | Asynchronous middleware that decouples producers and consumers, and the JMS, MQTT, AMQP, and STOMP protocols |
| 02 | [RabbitMQ](docs/02-introduction.md) | Core concepts, messaging protocols, queue types, and exchange types |
| 03 | [Installing RabbitMQ](docs/03-rabbitmq-install.md) | Server and Docker install, the management plugin, and the Python client |

## Exchanges

| # | Topic | Description |
| --- | --- | --- |
| 04 | [Direct Exchange](docs/04-direct-exchange.md) | Exact routing-key matching, with a producer and consumer |
| 05 | [Topic Exchange](docs/05-topic-exchange.md) | Pattern-based routing keys for categories, priorities, and regions |
| 06 | [Fanout Exchange](docs/06-fanout-exchange.md) | Broadcast delivery to every bound queue |
| 07 | [Headers Exchange](docs/07-headers-exchange.md) | Routing on message header attributes instead of a routing key |

## Delivery and Reliability

| # | Topic | Description |
| --- | --- | --- |
| 08 | [Message Properties](docs/08-message-properties.md) | Metadata on a message, including persistence, priority, expiration, and headers |
| 09 | [Default Exchange](docs/09-default-exchange.md) | The nameless direct exchange bound to every queue by queue name |
| 10 | [Message Reliability](docs/10-message-reliability.md) | Durable queues, persistent messages, acknowledgments, publisher confirms, and mandatory publish |
| 11 | [Message Recovery](docs/11-message-recovery.md) | Alternate exchanges for unroutable messages and dead-letter exchanges |
| 12 | [Client Properties](docs/12-client-properties.md) | Connection metadata the client sends during the AMQP handshake |

## Consumer Patterns

| # | Topic | Description |
| --- | --- | --- |
| 13 | [Accumulating Backlog](docs/13-accumulating-backlog.md) | What happens when a consumer falls behind, and TTL, queue length limits, and scaling |
| 14 | [Competing Consumers](docs/14-competing-consumers.md) | Several consumers on one queue, and how deliveries are load-balanced |

## Advanced Routing

| # | Topic | Description |
| --- | --- | --- |
| 15 | [Exchange-to-Exchange (E2E) Binding](docs/15-exchange-to-exchange-binding.md) | Binding one exchange to another for multi-stage routing |
| 16 | [Consistent Hashing Exchange](docs/16-consistent-hashing-exchange.md) | Sticky, even distribution of messages across queues using consistent hashing |

## Clustering

| # | Topic | Description |
| --- | --- | --- |
| 17 | [RabbitMQ Cluster](docs/17-cluster.md) | Node names, the Erlang cookie, metadata replication, and how nodes form a cluster |
| 18 | [Manual Cluster Formation](docs/18-manual-cluster-formation.md) | A three-node cluster with Docker Compose, `rabbitmqctl`, and cross-node routing |
| 19 | [Peer Discovery](docs/19-peer-discovery.md) | Static config, DNS, Kubernetes, and etcd discovery |

## High Availability

| # | Topic | Description |
| --- | --- | --- |
| 20 | [Quorum Queues](docs/20-quorum-queues.md) | Durable, replicated queues using Raft consensus for high availability |
| 21 | [Streams](docs/21-streams.md) | Append-only message logs with non-destructive consumption, replay, and retention policies |

## Multi-Site

| # | Topic | Description |
| --- | --- | --- |
| 22 | [Federation](docs/22-federation.md) | Forward messages between independent brokers or clusters across networks |
