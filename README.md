# mm2-lag-bridge

Copies MirrorMaker 2's replication progress into consumer groups on the source cluster, so ordinary consumer-group
lag tools ([klag-exporter](https://github.com/softwaremill/klag-exporter), [KMinion](https://github.com/redpanda-data/kminion),
[Burrow](https://github.com/linkedin/Burrow), Amazon MSK's lag metrics, `kafka-consumer-groups.sh`) can monitor MM2.

## Why

MM2's `MirrorSourceConnector` doesn't commit to a consumer group. It stores its position in Kafka Connect's offsets
topic, so lag tools can't see it, and MM2's own metrics only update while records flow, so they can't tell a stuck
pipeline from an idle one.

## How it works

1. **Reads Kafka Connect's offsets and configs topics** from the beginning and keeps following them. They live on the
   cluster the Connect workers use, usually the target. The offsets are what MM2 has written to the target and
   committed, and the configs say which source partitions each connector's tasks are assigned.
2. **Commits MM2's progress.** Every `interval_seconds`, for each source partition that moved, it commits `offset + 1`
   to the connector's consumer group on the source cluster.
3. **Seeds partitions MM2 hasn't committed yet, when their start is certain.** An assigned partition with no offset
   in the group gets the first offset still in the partition, so it shows up in lag tools. That's only when the
   connector uses `auto.offset.reset=earliest` (MM2's default) and no other `source.consumer.group.id` to start from.
   Otherwise, or when the group already has an offset (including after MM2's offsets are reset), the group is left
   alone until MM2 commits. Seeding needs the configs topic; without one, partitions MM2 hasn't committed yet don't
   show up in lag tools.

Notes:
- **The group lags MM2 by up to Connect's `offset.flush.interval.ms` plus `interval_seconds`.** If a pass takes
  longer than `interval_seconds`, it logs a warning.
- **When MM2's offsets are reset, the group keeps its offsets** until MM2 commits new ones. If the connector's
  `source.consumer.group.id` is this group, that's where MM2 resumes from.
- **Use a dedicated group.** MM2 never joins it, so it stays empty and accepts commits. Don't point this at a group
  that real consumers use. MM2's own `source.consumer.group.id` is a good choice: MM2 only reads it at first start.

## Configuration

```yaml
interval_seconds: 10                         # default 10
halt_on_error: false                         # default false; see Errors below

clusters:                                    # librdkafka settings for each cluster, by name
  source:
    bootstrap.servers: source:9092
    security.protocol: SASL_SSL
    sasl.mechanism: SCRAM-SHA-512
    sasl.username: mm2-lag-bridge
    sasl.password: <%= ENV.fetch("SOURCE_PASSWORD") %>
  target:
    bootstrap.servers: target:9092

consumer_groups:
  - name: mm2-source-to-target               # the group to keep in step with MM2
    cluster: source                          # the cluster it's on: the connector's source
    kafka_connect:
      cluster: target                        # the cluster the connector's Kafka Connect topics are on
      connector_name: MirrorSourceConnector  # the MirrorSourceConnector whose progress it tracks
      offsets_topic: mm2-offsets.source.internal
      configs_topic: mm2-configs.source.internal   # optional, for seeding
```

List one entry per connector, with the offsets and configs topics it uses. On a self-hosted cluster every connector
shares the same pair; on MSK Connect each has its own. Either way, one process can track them all.

The file is rendered with ERB, so secrets can come from the environment. Cluster settings are passed to
[librdkafka](https://github.com/confluentinc/librdkafka/blob/master/CONFIGURATION.md) as-is, so any security setup it
supports works (SCRAM, PLAIN, mTLS, OAUTHBEARER/OIDC, Kerberos).

Permissions:
- **Kafka Connect's cluster:** read the offsets and configs topics.
- **Each source cluster:** describe and read the consumer groups, and read the mirrored topics.

## Errors

If a cluster or topic can't be reached, or a commit fails, it logs an `ERROR` and retries on the next pass. Only the
groups that depend on what failed wait; the rest keep syncing. Expected, temporary conditions (a group coordinator
that isn't ready yet, a group with active members, a slow pass) are logged as `WARN`.

With `halt_on_error: true`, it exits with status 1 on the first `ERROR` instead. Under a supervisor like Kubernetes
that makes problems with mm2-lag-bridge itself show up as a crash loop, separate from lag alerts, at the cost of
stopping every group it syncs while one thing is broken.

## Running

Requires Ruby 3.1+.

```sh
gem install mm2-lag-bridge
mm2-lag-bridge config.yml
```

From a checkout, use `bundle install` and `bundle exec exe/mm2-lag-bridge config.yml`.

## Example

`docker-compose.yml` runs the dependencies: two Kafka clusters and a Connect worker mirroring `orders` from `source`
to `target` with `MirrorSourceConnector`. mm2-lag-bridge runs on your machine against them, using
`example/config.yml`.

```sh
docker compose up -d
bundle install
bundle exec exe/mm2-lag-bridge example/config.yml
```

In another terminal:

```sh
# The mm2-source-to-target group on the source cluster now tracks MM2's progress
docker compose exec source /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server source:9092 --describe --group mm2-source-to-target

# Stop MM2 and produce more: lag shows up in the group
docker compose stop connect
seq 1 500 | docker compose exec -T source /opt/kafka/bin/kafka-console-producer.sh \
  --bootstrap-server source:9092 --topic orders

# Start it again and lag clears
docker compose start connect
```

`docker compose down -v` cleans up.

## Development

```sh
bundle install
bundle exec rspec                       # unit tests, no Kafka needed

docker compose up -d                    # integration tests run against the example stack
bundle exec rspec --tag integration
docker compose down -v
```

The stack runs Kafka 3.9.2 by default. `KAFKA_VERSION` sets the brokers' version and `MM2_VERSION` the Connect
worker's (defaulting to `KAFKA_VERSION`), e.g. `KAFKA_VERSION=4.4.0 docker compose up -d`. CI runs the integration
tests against every pairing of broker and MM2 versions, using the latest patch of each Kafka release from 3.7 on.

## License

[Apache License 2.0](LICENSE)
