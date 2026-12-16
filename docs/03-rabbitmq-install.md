# Installing RabbitMQ

## Server Install

Team RabbitMQ provides APT repositories containing RabbitMQ server packages and supported Erlang versions for Debian and Ubuntu.

Follow the official installation instructions:

https://www.rabbitmq.com/docs/install-debian

Once installed, verify that the service is running:

    $ systemctl status rabbitmq-server.service

### RabbitMQ Plugins

Plugins are optional components that extend the RabbitMQ server with additional features, integrations, and capabilities beyond what the core server provides.

To list the available plugins:

    $ sudo rabbitmq-plugins list

### RabbitMQ Management Plugin

One of the most commonly used plugins is the **management** plugin, which provides a web-based UI for monitoring and managing RabbitMQ. To enable it:

    $ sudo rabbitmq-plugins enable rabbitmq_management

After enabling, access the management interface in your browser at:

http://localhost:15672

The default credentials are `guest` / `guest`.

> **Note:** A standard RabbitMQ installation restricts the `guest` account to loopback connections only. Production environments should use separately created accounts with secure credentials.

### Default Ports

The following table shows the default listening ports when the corresponding listeners or plugins are enabled:

| **Port**  | **Protocol / Service**  | **Purpose**                        |
|-----------|-------------------------|------------------------------------|
| 5672      | AMQP                    | Application messaging (0-9-1 and 1.0) |
| 5671      | AMQP over TLS           | Encrypted application messaging    |
| 1883      | MQTT                    | IoT and lightweight messaging      |
| 8883      | MQTT over TLS           | Encrypted MQTT messaging           |
| 61613     | STOMP                   | Text-based messaging               |
| 61614     | STOMP over TLS          | Encrypted STOMP messaging          |
| 5552      | RabbitMQ Stream         | Stream protocol messaging          |
| 5551      | RabbitMQ Stream over TLS| Encrypted stream messaging         |
| 4369      | EPMD                    | Erlang node discovery              |
| 25672     | Erlang distribution     | Clustering and CLI communication   |
| 15672     | HTTP                    | Management UI and HTTP API         |
| 15671     | HTTPS                   | Secure management UI and HTTP API  |
| 15692     | HTTP / Prometheus       | Prometheus metrics (requires `rabbitmq_prometheus` plugin) |

To inspect the active listeners:

    $ sudo rabbitmq-diagnostics listeners

## Docker Install

RabbitMQ has official Docker images available on Docker Hub.

To pull the RabbitMQ 4.x image with the management plugin:

    $ docker pull rabbitmq:4.4.2-management

> **Note:** The `-management` Docker image ships with the `rabbitmq_management` and `rabbitmq_prometheus` plugins pre-enabled. On a native install, these plugins must be enabled manually.

Start a RabbitMQ container:

```bash
docker run -d \
    --hostname rabbitmq \
    --name rabbitmq \
    -p 127.0.0.1:8081:15672 \
    -p 127.0.0.1:5672:5672 \
    -v rabbitmq-data:/var/lib/rabbitmq \
    -e RABBITMQ_DEFAULT_USER=admin \
    -e RABBITMQ_DEFAULT_PASS='change-this-password' \
    rabbitmq:4.4.2-management
```

<img src="../pics/rabbitmq-container.png" alt="segment" width="700">

| Option                               | Purpose                                              |
|--------------------------------------|------------------------------------------------------|
| `--hostname rabbitmq`                | Provides a predictable default RabbitMQ node name    |
| `--name rabbitmq`                    | Provides a predictable Docker container name         |
| `-p 127.0.0.1:8081:15672`            | Exposes the management UI locally                    |
| `-p 127.0.0.1:5672:5672`             | Exposes the AMQP listener locally                    |
| `-v rabbitmq-data:/var/lib/rabbitmq` | Preserves RabbitMQ data across container recreation  |
| `RABBITMQ_DEFAULT_USER`              | Configures the initial user                          |
| `RABBITMQ_DEFAULT_PASS`              | Configures the initial password                      |
| `rabbitmq:4.4.2-management`          | Uses the RabbitMQ 4.4.2 management image             |

> **Note:** RabbitMQ stores data based on the **node name**, which defaults to the hostname. Setting `--hostname` ensures a predictable node name (e.g., `rabbit@rabbitmq`), and the `-v` volume mount preserves data across container recreation. The initial credentials are applied only when initializing a fresh database — they do not overwrite existing users in a previously initialized volume. For reproducible deployments, pin a specific RabbitMQ release rather than using a floating image tag.

After a few seconds, verify the container started successfully:

    $ docker logs rabbitmq

Access the management UI at (credentials: `admin` / `change-this-password`):

http://localhost:8081

To open an interactive shell inside the container:

    $ docker exec -it rabbitmq bash

## Managing RabbitMQ

RabbitMQ provides several command-line tools for administration:

| Tool                      | Purpose                                      |
|---------------------------|----------------------------------------------|
| `rabbitmqctl`             | Broker administration                        |
| `rabbitmqadmin`           | HTTP API-based administration                |
| `rabbitmq-diagnostics`    | Health checks, diagnostics, and troubleshooting |
| `rabbitmq-plugins`        | Plugin management                            |
| `rabbitmq-queues`         | Queue-specific administrative operations     |
| `rabbitmq-streams`        | Stream-specific administrative operations    |
| `rabbitmq-upgrade`        | Upgrade-related operations                   |

The two most commonly used are `rabbitmqctl` and `rabbitmqadmin`.

<img src="../pics/rabbitmq-mgmt.png" alt="segment" width="700">

- `rabbitmqctl`

    The primary CLI tool for broker administration — managing users, virtual hosts, permissions, policies, cluster membership, and node state.

    Example (remote node):

        $ rabbitmqctl -n rabbit@rabbitmq-server list_queues

    > **Note:** `rabbitmqctl start_app` and `stop_app` control the RabbitMQ application within an existing Erlang runtime — they do not start or stop the server process itself. To restart the entire server on a systemd-based system, use `sudo systemctl restart rabbitmq-server`.

- `rabbitmqadmin`

    A CLI tool that wraps the management plugin's HTTP API — useful for managing queues, exchanges, bindings, users, publishing messages, and fetching statistics.

    > **Note:** Although the HTTP API supports publishing and retrieving messages, normal application messaging should use a dedicated messaging protocol such as AMQP.

    - **`rabbitmqadmin` v1:** The original Python-based utility, bundled with the management plugin. No longer actively developed.
    - **`rabbitmqadmin` v2:** The recommended standalone command-line utility, distributed as a native executable.

    **Installation and documentation:**

    - [rabbitmqadmin v2 documentation](https://www.rabbitmq.com/docs/management-cli)
    - [rabbitmqadmin v2 GitHub releases](https://github.com/rabbitmq/rabbitmqadmin-ng/releases)
    - [RabbitMQ HTTP API reference](http://localhost:15672/api/index.html)

| Feature                      | `rabbitmqctl`                            | `rabbitmqadmin`                                |
|------------------------------|------------------------------------------|------------------------------------------------|
| **Access Method**            | Erlang distribution                      | HTTP/HTTPS API                                 |
| **Local Access**             | Yes                                      | Yes                                            |
| **Remote Access**            | Yes (requires Erlang cookie)             | Yes (requires HTTP API credentials)            |
| **Installation**             | Bundled with RabbitMQ                    | Standalone tool (v2)                           |
| **Management Plugin Required** | No                                     | Yes                                            |
| **Primary Use Case**         | Broker and cluster administration        | HTTP-based administration                      |
| **Typical Server Port**      | 25672                                    | 15672 / 15671                                  |

## RabbitMQ AMQP 0-9-1 Client Libraries

Client libraries provide language-specific interfaces for applications to communicate with the RabbitMQ broker.

| **Language**               | **Client Library**                                                     | **RabbitMQ Team Support** |
|----------------------------|------------------------------------------------------------------------|---------------------------|
| **Python**                 | [pika](https://pika.readthedocs.io/)                                   | Yes                       |
| **Python (async)**         | [aio-pika](https://github.com/mosquito/aio-pika)                       | Community                 |
| **Java**                   | [RabbitMQ Java Client](https://www.rabbitmq.com/java-client.html)      | Yes                       |
| **C# (.NET)**              | [RabbitMQ .NET Client](https://www.rabbitmq.com/dotnet.html)           | Yes                       |
| **Go**                     | [amqp091-go](https://github.com/rabbitmq/amqp091-go)                   | Yes                       |
| **Erlang**                 | [amqp_client](https://www.rabbitmq.com/erlang-client-user-guide.html)  | Yes                       |
| **Ruby**                   | [bunny](https://github.com/ruby-amqp/bunny)                            | Yes                       |
| **PHP**                    | [php-amqplib](https://github.com/php-amqplib/php-amqplib)              | Yes                       |
| **Swift**                  | [BunnySwift](https://github.com/michaelklishin/bunny-swift)            | Yes                       |
| **JavaScript / Node.js**   | [amqplib](https://github.com/amqp-node/amqplib)                        | Community                 |
| **C**                      | [rabbitmq-c](https://github.com/alanxz/rabbitmq-c)                     | Community                 |
| **C++**                    | [AMQP-CPP](https://github.com/CopernicaMarketingSoftware/AMQP-CPP)     | Community                 |
| **Elixir**                 | [amqp](https://hexdocs.pm/amqp/AMQP.html)                              | Community                 |
| **Rust**                   | [lapin](https://github.com/amqp-rs/lapin)                              | Community                 |
| **Perl**                   | [Net::AMQP::RabbitMQ](https://metacpan.org/pod/Net::AMQP::RabbitMQ)    | Community                 |
| **Haskell**                | [amqp](https://hackage.haskell.org/package/amqp)                       | Community                 |

For a complete list of client libraries and developer tools, see the [official client libraries and developer tools](https://www.rabbitmq.com/client-libraries/devtools) reference.

---

[← Previous: RabbitMQ Introduction](02-introduction.md) | [Next: Direct Exchange →](04-direct-exchange.md)
