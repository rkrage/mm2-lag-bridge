# mm2-cg-sync

Copies MirrorMaker 2's replication progress into consumer groups on the source cluster, so ordinary consumer-group
lag tools ([klag-exporter](https://github.com/softwaremill/klag-exporter), [KMinion](https://github.com/redpanda-data/kminion),
[Burrow](https://github.com/linkedin/Burrow), Amazon MSK's lag metrics, `kafka-consumer-groups.sh`) can monitor MM2.

## Why

MM2's `MirrorSourceConnector` doesn't commit to a consumer group. It stores its position in Kafka Connect's offsets
topic, so lag tools can't see it, and MM2's own metrics only update while records flow, so they can't tell a stuck
pipeline from an idle one.

## How it works

1. Reads Kafka Connect's offsets topic (on the cluster the Connect workers use, usually the target) from the
   beginning and keeps following it. These are the offsets MM2 has written to the target and committed.
2. Every `interval_seconds`, commits `offset + 1` for each source partition that moved to the connector's consumer
   group on the source cluster.

Notes:
- **The group lags MM2 by up to Connect's `offset.flush.interval.ms` plus `interval_seconds`.**
- **Partitions MM2 hasn't committed yet aren't in the group,** so lag tools won't show them.
- **When MM2's offsets are reset (tombstoned), the group keeps its last offsets** until MM2 commits new ones.
- **Use a dedicated group.** MM2 never joins it, so it stays empty and accepts commits. Don't point this at a group
  that real consumers use.

## Configuration

```yaml
interval_seconds: 10                         # default 10
offsets:
  topic: mm2-offsets.source.internal         # Kafka Connect's offsets topic
  kafka:                                     # librdkafka settings for the cluster it's on
    bootstrap.servers: target:9092
connectors:
  - name: MirrorSourceConnector              # connector name, as in the offsets topic
    group: mm2-source-to-target              # consumer group to commit to, on the source cluster
    source:                                  # librdkafka settings for the source cluster
      bootstrap.servers: source:9092
      security.protocol: SASL_SSL
      sasl.mechanism: SCRAM-SHA-512
      sasl.username: mm2-cg-sync
      sasl.password: <%= ENV.fetch("SOURCE_PASSWORD") %>
```

The file is rendered with ERB, so secrets can come from the environment. Cluster settings are passed to
[librdkafka](https://github.com/confluentinc/librdkafka/blob/master/CONFIGURATION.md) as-is, so any security setup it
supports works (SCRAM, PLAIN, mTLS, OAUTHBEARER/OIDC, Kerberos).

Permissions:
- **Offsets cluster:** read the offsets topic.
- **Source cluster:** describe and read the consumer groups, and read the mirrored topics.

## Running

Requires Ruby 3.1+.

```sh
bundle install
bundle exec exe/mm2-cg-sync config.yml
```

Or with Docker:

```sh
docker build -t mm2-cg-sync .
docker run -v "$PWD/config.yml:/config/config.yml:ro" mm2-cg-sync
```

## Example

`docker-compose.yml` runs a complete setup: two Kafka clusters, a Connect worker mirroring `orders` from `source` to
`target` with `MirrorSourceConnector`, and mm2-cg-sync keeping the `mm2-source-to-target` group in step.

```sh
docker compose up -d --build

# The group on the source cluster now tracks MM2's progress
docker compose exec source /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server source:9092 --describe --group mm2-source-to-target

# Stop MM2 and produce more: lag shows up in the group
docker compose stop connect
seq 1 500 | docker compose exec -T source /opt/kafka/bin/kafka-console-producer.sh \
  --bootstrap-server source:9092 --topic orders

# Start it again and lag clears
docker compose start connect

docker compose down -v
```

## Development

```sh
bundle install
bundle exec rspec
```
