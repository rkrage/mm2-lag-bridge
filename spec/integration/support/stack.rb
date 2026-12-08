# frozen_string_literal: true

require "json"
require "logger"
require "net/http"
require "securerandom"
require "stringio"
require "timeout"

# Helpers for driving the docker compose stack (`docker compose up -d`): a source cluster on localhost:19092, a target
# cluster on localhost:29092, and a Kafka Connect worker (attached to the target) with its REST API on localhost:8083.
module Stack
  SOURCE = "localhost:19092"
  TARGET = "localhost:29092"
  CONNECT = URI("http://localhost:8083")
  OFFSETS_TOPIC = "mm2-example-offsets"
  CONFIGS_TOPIC = "mm2-example-configs"
  TIMEOUT = 90

  def wait_until(description, timeout: TIMEOUT)
    deadline = Time.now + timeout
    sleep 0.5 until yield || Time.now > deadline
    raise "timed out waiting for #{description}" unless yield
  end

  # --- Kafka ---------------------------------------------------------------------------------------------------------

  def unique(prefix)
    "#{prefix}-#{SecureRandom.hex(4)}"
  end

  def create_topic(name, partitions:)
    admin = Rdkafka::Config.new("bootstrap.servers" => SOURCE).admin
    admin.create_topic(name, partitions, 1).wait(max_wait_timeout_ms: 30_000)
  ensure
    admin&.close
  end

  # Produces count records, spread evenly across the topic's partitions.
  def produce(topic, count, partitions:)
    producer = Rdkafka::Config.new("bootstrap.servers" => SOURCE).producer
    Array.new(count) { |i| producer.produce(topic: topic, payload: "record-#{i}", partition: i % partitions) }
      .each(&:wait)
  ensure
    producer&.close
  end

  def source_consumer(group)
    @source_consumers ||= {}
    @source_consumers[group] ||= Rdkafka::Config.new("bootstrap.servers" => SOURCE, "group.id" => group).consumer
  end

  def close_source_consumers
    (@source_consumers || {}).each_value(&:close)
    @source_consumers = {}
  end

  def topic_exists?(bootstrap_servers, name)
    admin = Rdkafka::Config.new("bootstrap.servers" => bootstrap_servers).admin
    admin.describe_topics([name]).wait(max_wait_timeout_ms: 10_000).topics.first[:error].nil?
  rescue Rdkafka::RdkafkaError
    false
  ensure
    admin&.close
  end

  # { partition => next offset to be written }
  def end_offsets(topic, partitions:)
    consumer = source_consumer("mm2-lag-bridge-test-watermarks")
    Array.new(partitions) { |p| [p, consumer.query_watermark_offsets(topic, p).last] }.to_h
  end

  # { partition => committed offset, or nil }. Retries while the group's coordinator isn't ready yet: a fresh cluster
  # sets coordinators up on demand and answers "not coordinator" until then.
  def committed_offsets(group, topic, partitions:)
    deadline = Time.now + TIMEOUT
    list = Rdkafka::Consumer::TopicPartitionList.new
    list.add_topic(topic, Array.new(partitions) { |p| p })
    begin
      source_consumer(group).committed(list, 10_000).to_h.fetch(topic).to_h { |p| [p.partition, p.offset] }
    rescue Rdkafka::RdkafkaError => e
      raise unless MM2LagBridge::GroupCommitter::COORDINATOR_NOT_READY.include?(e.code) && Time.now < deadline

      sleep 0.5
      retry
    end
  end

  # --- Kafka Connect -------------------------------------------------------------------------------------------------

  def connect_request(method, path, body = nil)
    request = Net::HTTP.const_get(method.capitalize).new(CONNECT + path, "Content-Type" => "application/json")
    request.body = JSON.generate(body) if body
    response = Net::HTTP.start(CONNECT.host, CONNECT.port) { |http| http.request(request) }
    JSON.parse(response.body) unless response.body.to_s.empty?
  end

  # A MirrorSourceConnector mirroring one topic from the source to the target.
  def create_connector(name, topic, settings = {})
    connect_request(:put, "/connectors/#{name}/config", {
      "connector.class" => "org.apache.kafka.connect.mirror.MirrorSourceConnector",
      "source.cluster.alias" => "source",
      "target.cluster.alias" => "target",
      "source.cluster.bootstrap.servers" => "source:9092",
      "target.cluster.bootstrap.servers" => "target:9092",
      "topics" => topic,
      "tasks.max" => "2",
      "replication.factor" => "1",
      "offset-syncs.topic.replication.factor" => "1",
      "sync.topic.acls.enabled" => "false",
    }.merge(settings))
  end

  def delete_connector(name)
    connect_request(:delete, "/connectors/#{name}")
  end

  def pause_connector(name) = connect_request(:put, "/connectors/#{name}/pause")
  def resume_connector(name) = connect_request(:put, "/connectors/#{name}/resume")
  def stop_connector(name) = connect_request(:put, "/connectors/#{name}/stop")
  def reset_connector_offsets(name) = connect_request(:delete, "/connectors/#{name}/offsets")

  # Connector and task states, e.g. ["RUNNING", ["RUNNING", "RUNNING"]].
  def connector_state(name)
    status = connect_request(:get, "/connectors/#{name}/status")
    [status.dig("connector", "state"), status.fetch("tasks", []).map { |task| task["state"] }]
  rescue SystemCallError, JSON::ParserError
    [nil, []]
  end

  def wait_for_connector(name, state)
    wait_until("#{name} to be #{state}") do
      connector, tasks = connector_state(name)
      connector == state && (state == "STOPPED" || (tasks.any? && tasks.all?(state)))
    end
  end

  # --- mm2-lag-bridge ------------------------------------------------------------------------------------------------

  # groups: [{ name:, connector:, offsets_topic:, configs_topic: }]. The topics default to the worker's; a nil
  # configs_topic leaves it out.
  def bridge_config(groups, halt_on_error: false)
    MM2LagBridge::Config.new(
      "interval_seconds" => 1,
      "halt_on_error" => halt_on_error,
      "clusters" => {
        "source" => { "bootstrap.servers" => SOURCE },
        "target" => { "bootstrap.servers" => TARGET },
      },
      "consumer_groups" => groups.map do |group|
        connect = {
          "cluster" => "target",
          "connector_name" => group.fetch(:connector),
          "offsets_topic" => group.fetch(:offsets_topic, OFFSETS_TOPIC),
          "configs_topic" => group.fetch(:configs_topic, CONFIGS_TOPIC),
        }
        { "name" => group.fetch(:name), "cluster" => "source", "kafka_connect" => connect.compact }
      end
    )
  end

  # Runs mm2-lag-bridge in a thread for the duration of the block. Its log is in bridge_log.
  def run_bridge(groups)
    Rdkafka::Config.logger = MM2LagBridge::LibrdkafkaLogger.new(Logger.new(bridge_log))
    app = MM2LagBridge::App.new(bridge_config(groups), logger: Logger.new(bridge_log))
    thread = Thread.new { app.run }
    yield
  ensure
    app&.stop
    thread&.join(10)
  end

  def bridge_log
    @bridge_log ||= StringIO.new
  end
end
