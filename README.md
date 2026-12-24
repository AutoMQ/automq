<h1 align="center">
  <img src="docs/images/automq-banner.svg" width="100%" alt="AutoMQ — Diskless Kafka® on S3">
</h1>

<p align="center">
  <strong><a href="#quick-start">Quick start</a></strong> ·
  <a href="https://docs.automq.com/automq/what-is-automq/overview?utm_source=github_automq">Documentation</a> ·
  <a href="#benchmarks">Benchmarks</a> ·
  <a href="https://account.automq.cloud?utm_source=github&amp;utm_medium=readme&amp;utm_campaign=playground">Playground</a> ·
  <a href="https://go.automq.com/slack">Slack</a>
</p>

AutoMQ is a distribution of Apache Kafka® that stores partition data in object storage.
You can add brokers or move partitions between them without copying historical data.
You can keep your existing [Kafka clients](https://docs.automq.com/automq/what-is-automq/compatibility-with-apache-kafka).

## Customer stories

[![AutoMQ customer stories featuring Adobe, Booking.com, Honda, Grab, Trip.com, Tencent, HubSpot, Workday, JD.com, LG U+, Bambu Lab, Laravel, XPENG, Geely, Tencent Music, miHoYo, FunPlus, Hungry Studio, Avia Games and iQIYI](docs/images/automq-customers.png)](https://www.automq.com/customers?utm_source=github&utm_medium=readme&utm_campaign=customer-cases)

- [Grab](https://www.automq.com/customers/grab?utm_source=github&utm_medium=readme&utm_campaign=customer-cases) cut cluster-wide partition reassignment from six hours to under a minute.
- [Laravel](https://www.automq.com/blog/laravel-mimir-automq-observability-aws?utm_source=github&utm_medium=readme&utm_campaign=customer-cases) uses AutoMQ to ingest metrics for Grafana Mimir on AWS.
- [FunPlus](https://www.automq.com/blog/funplus-zero-cross-az-cost-migrated-from-msk-to-automq?utm_source=github&utm_medium=readme&utm_campaign=customer-cases) migrated from Amazon MSK and eliminated cross-AZ charges for Kafka traffic.

[Explore all customer stories →](https://www.automq.com/customers?utm_source=github&utm_medium=readme&utm_campaign=customer-cases)

## Quick start

Run one broker and an S3-compatible object store locally, then send and read a message.
You need Docker, Docker Compose v2 or later, at least 4 GB of memory allocated to Docker, and free host ports `9000` and `9001`.

> [!NOTE]
> Use an isolated development machine. This example publishes the object store on the host with demo credentials and public buckets.
> The Compose file uses the `automq_net` network and the `10.6.0.0/16` subnet. Check for conflicts with existing Docker networks before starting.

**1. Start AutoMQ 1.7.5** in a new directory.

```sh
mkdir automq-quickstart && cd automq-quickstart
curl -fsSLO https://raw.githubusercontent.com/AutoMQ/automq/1.7.5/docker/docker-compose.yaml
docker compose up -d
```

**2. Create a topic.** Run the Kafka commands inside the broker container, where `server1:9092` is reachable.
The broker may take a few seconds to start. If the command times out, check `docker compose logs server1` and retry.

```sh
docker compose exec -T server1 /opt/automq/kafka/bin/kafka-topics.sh \
  --bootstrap-server server1:9092 --create --if-not-exists \
  --topic hello-automq --partitions 1 --replication-factor 1
```

**3. Write and read one message.**

```sh
printf 'hello from AutoMQ\n' | docker compose exec -T server1 \
  /opt/automq/kafka/bin/kafka-console-producer.sh \
  --bootstrap-server server1:9092 --topic hello-automq

docker compose exec -T server1 /opt/automq/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server server1:9092 --topic hello-automq \
  --from-beginning --max-messages 1 --timeout-ms 30000
```

The consumer should print `hello from AutoMQ` and exit.

**4. Remove the example containers and their data.**

```sh
docker compose down -v
```

For a multi-node cluster, see the deployment guides for
[Docker](https://docs.automq.com/automq/getting-started/deploy-multi-nodes-test-cluster-on-docker),
[Linux](https://docs.automq.com/automq/deployment/deploy-multi-nodes-cluster-on-linux), and
[Kubernetes](https://docs.automq.com/automq/deployment/deploy-multi-nodes-cluster-on-kubernetes).

## Why AutoMQ?

| Operation | Apache Kafka with broker-local storage | AutoMQ with shared object storage |
| --- | --- | --- |
| Move a partition | A new replica must copy the partition log before it can take over. | The new broker opens the existing log in shared storage. |
| Retain more history | Provision disk capacity on brokers for the additional data. | Increase retention independently of broker disk capacity. |
| Handle a traffic spike | Adding brokers also involves redistributing replicas. | Add compute and rebalance partition ownership without moving historical data. |

## Architecture

![AutoMQ architecture showing Kafka brokers, the storage layer and shared object storage](docs/images/automq_simple_arch.png)

AutoMQ keeps Kafka's request processing and replaces the broker-local log with a shared log.

- [S3Stream](s3stream/) writes records to a write-ahead log (WAL), batches them into objects, and caches reads.
- [Auto Balancer](core/src/main/java/kafka/autobalancer/) distributes partitions and traffic across brokers as the workload changes.
- [ZeroZone](core/src/main/java/kafka/automq/zerozone/) routes traffic within an availability zone to reduce cross-zone transfers in multi-AZ deployments.

See the [architecture overview](https://docs.automq.com/automq/architecture/overview) for the read and write paths.

## Table Topic

A Table Topic writes records from a Kafka topic to an Apache Iceberg® table.
Producers keep using the Kafka API, and analytics engines can query the table directly.

[Try Table Topic locally](https://docs.automq.com/automq/table-topic/table-topic-quick-start) · [Read about Amazon S3 Tables integration](https://www.automq.com/blog/automq-table-topic-seamless-integration-with-s3-tables-and-iceberg)

## Benchmarks

Throughput, latency, and cost depend on the workload, storage configuration, and deployment topology.
Use the [benchmark configuration and results](https://docs.automq.com/automq/benchmarks/automq-vs-apache-kafka-benchmarks-and-cost)
and the [AWS bill comparison](https://www.automq.com/blog/automq-vs-apache-kafka-a-real-aws-cloud-bill-comparison)
to compare with your deployment. For your own tests, see the [Prometheus metrics reference](https://docs.automq.com/automq/observability/prometheus-metrics).

## Community and contributing

- Discuss AutoMQ on [Slack](https://go.automq.com/slack) or [WeChat](docs/images/automq-wechat.png).
- [Report an issue](https://github.com/AutoMQ/automq/issues) or pick a [good first issue](https://github.com/AutoMQ/automq/issues?q=is%3Aissue+is%3Aopen+label%3A%22good+first+issue%22).
- Read the [contributing guide](CONTRIBUTING_GUIDE.md) and [code of conduct](CODE_OF_CONDUCT.md).
- Follow [GitHub releases](https://github.com/AutoMQ/automq/releases) for updates.

## AutoMQ Enterprise Edition

AutoMQ Enterprise Edition adds a control plane for cluster management and observability.
[AutoMQ Linking](https://www.automq.com/kafka-linking-apache-kafka-migration-and-replication) supports migration and replication between Kafka-compatible clusters.

[Install on AWS](https://docs.automq.com/automq-cloud/getting-started/install-byoc-environment/aws/install-automq-on-aws) · [Alibaba Cloud Marketplace](https://market.aliyun.com/products/55530001/cmgj00065841.html) · [Contact us](https://www.automq.com/contact?utm_source=github_automq)

## License

AutoMQ is licensed under the [Apache License 2.0](LICENSE).

## Trademarks

Apache®, Apache Kafka®, Kafka®, Apache Iceberg®, Iceberg® and associated open source project names are trademarks of the Apache Software Foundation.
