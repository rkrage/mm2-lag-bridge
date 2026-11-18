#!/bin/bash
# Creates the example topic with some records, then registers MirrorSourceConnector with the Connect worker.
set -euo pipefail

/opt/kafka/bin/kafka-topics.sh --bootstrap-server source:9092 --create --if-not-exists \
  --topic orders --partitions 4 --replication-factor 1
seq 1 1000 | sed 's/^/order-/' | /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server source:9092 --topic orders

until wget -qO- http://connect:8083/connectors >/dev/null 2>&1; do sleep 2; done
wget -qO- --header "Content-Type: application/json" --post-file /example/connector.json \
  http://connect:8083/connectors >/dev/null || echo "connector already exists"
echo "registered MirrorSourceConnector"
