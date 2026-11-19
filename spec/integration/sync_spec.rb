# frozen_string_literal: true

require "logger"
require "net/http"
require "securerandom"
require "stringio"

# Runs against the docker compose stack (`docker compose up -d`): MM2 mirrors `orders` from the source cluster
# (localhost:19092) to the target (localhost:29092), and its Connect worker's REST API is on localhost:8083.
RSpec.describe "mm2-lag-bridge against MirrorMaker 2", :integration do
  SOURCE = "localhost:19092"
  TARGET = "localhost:29092"
  CONNECT = URI("http://localhost:8083")
  CONNECTOR = "mirror-source"
  TOPIC = "orders"
  TIMEOUT = 90

  # A fresh group per run, so earlier runs don't affect this one.
  let(:group) { "mm2-lag-bridge-test-#{SecureRandom.hex(4)}" }
  let(:log) { StringIO.new }
  let(:config) do
    MM2LagBridge::Config.new(
      "interval_seconds" => 1,
      "connect" => {
        "offsets_topic" => "mm2-example-offsets",
        "configs_topic" => "mm2-example-configs",
        "kafka" => { "bootstrap.servers" => TARGET },
      },
      "connectors" => [{ "name" => CONNECTOR, "group" => group, "source" => { "bootstrap.servers" => SOURCE } }]
    )
  end
  let(:source) { Rdkafka::Config.new("bootstrap.servers" => SOURCE, "group.id" => group).consumer }

  before { wait_until("#{CONNECTOR} to be running") { connector_running? } }
  after { source.close }

  def connector_running?
    status = JSON.parse(Net::HTTP.get(CONNECT + "/connectors/#{CONNECTOR}/status"))
    status.dig("connector", "state") == "RUNNING" && status["tasks"].any? &&
      status["tasks"].all? { |task| task["state"] == "RUNNING" }
  rescue SystemCallError, JSON::ParserError
    false
  end

  def partitions
    @partitions ||= Rdkafka::Config.new("bootstrap.servers" => SOURCE).producer.then do |producer|
      producer.partition_count(TOPIC).tap { producer.close }
    end
  end

  def end_offsets
    Array.new(partitions) { |p| [p, source.query_watermark_offsets(TOPIC, p).last] }.to_h
  end

  # nil while the group coordinator isn't ready yet (a fresh cluster answers "not coordinator" at first).
  def committed_offsets
    list = Rdkafka::Consumer::TopicPartitionList.new
    list.add_topic(TOPIC, Array.new(partitions) { |p| p })
    source.committed(list, 10_000).to_h.fetch(TOPIC).to_h { |p| [p.partition, p.offset] }
  rescue Rdkafka::RdkafkaError
    nil
  end

  def produce(count)
    producer = Rdkafka::Config.new("bootstrap.servers" => SOURCE).producer
    Array.new(count) { |i| producer.produce(topic: TOPIC, payload: "test-#{i}", partition: i % partitions) }.each(&:wait)
  ensure
    producer&.close
  end

  def wait_until(description, timeout: TIMEOUT)
    deadline = Time.now + timeout
    sleep 0.5 until yield || Time.now > deadline
    raise "timed out waiting for #{description}" unless yield
  end

  def run_app
    app = MM2LagBridge::App.new(config, logger: Logger.new(log))
    thread = Thread.new { app.run }
    yield
  ensure
    app&.stop
    thread&.join(10)
  end

  it "warns and keeps going while the group has an active member, then catches up once it leaves" do
    member = Rdkafka::Config.new("bootstrap.servers" => SOURCE, "group.id" => group,
                                 "enable.auto.commit" => false).consumer
    member.subscribe(TOPIC)
    wait_until("the member to join the group") { member.poll(200) || !member.assignment.empty? }

    run_app do
      wait_until("a warning about the active member") { log.string.include?("#{group} has active members") }
      expect(log.string).not_to include("ERROR")
      expect(committed_offsets.values).to all(be_nil)

      member.close
      wait_until("the group to catch up once the member left") { committed_offsets == end_offsets }
    end
  rescue RuntimeError
    puts log.string
    raise
  ensure
    member&.close
  end

  it "keeps the group at MM2's progress as records are mirrored" do
    run_app do
      wait_until("the group to catch up with the source") { committed_offsets == end_offsets }

      produce(100)
      expected = end_offsets
      wait_until("the group to follow 100 new records") { committed_offsets == expected }
    end
  rescue RuntimeError
    puts log.string
    raise
  end
end
