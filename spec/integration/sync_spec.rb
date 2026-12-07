# frozen_string_literal: true

require_relative "support/stack"

# Each example creates its own topic, MirrorSourceConnector and consumer group, so examples don't affect each other.
RSpec.describe "mm2-lag-bridge against MirrorMaker 2", :integration do
  include Stack

  PARTITIONS = 2

  let(:topic) { unique("it") }
  let(:connector) { unique("it-mirror") }
  let(:group) { unique("it-group") }

  before { create_topic(topic, partitions: PARTITIONS) }

  after do |example|
    puts "mm2-lag-bridge log:\n#{bridge_log.string}" if example.exception
    delete_connector(connector)
    close_source_consumers
  end

  def committed = committed_offsets(group, topic, partitions: PARTITIONS)
  def ends = end_offsets(topic, partitions: PARTITIONS)

  def bridge(**topics, &block)
    run_bridge([{ name: group, connector: connector, **topics }], &block)
  end

  def wait_for_group_to_catch_up
    wait_until("#{group} to catch up with the source") { committed == ends }
  end

  # A connector whose tasks are assigned the (empty) topic, then paused, so records produced afterwards are on
  # assigned partitions that MM2 hasn't committed anything for.
  def create_paused_connector(settings = {})
    create_connector(connector, topic, settings)
    wait_for_connector(connector, "RUNNING")
    pause_connector(connector)
    wait_for_connector(connector, "PAUSED")
  end

  it "keeps the group at MM2's progress as records are mirrored" do
    produce(topic, 200, partitions: PARTITIONS)
    create_connector(connector, topic)

    bridge do
      wait_for_group_to_catch_up

      produce(topic, 100, partitions: PARTITIONS)
      wait_for_group_to_catch_up
    end
  end

  it "shows lag while MM2 is paused, and clears it when MM2 resumes" do
    produce(topic, 100, partitions: PARTITIONS)
    create_connector(connector, topic)

    bridge do
      wait_for_group_to_catch_up
      before = committed

      pause_connector(connector)
      wait_for_connector(connector, "PAUSED")
      produce(topic, 50, partitions: PARTITIONS)
      sleep 3 # longer than Connect's offset flush interval plus a couple of passes

      expect(committed).to eq(before)
      expect(ends.to_h { |p, offset| [p, offset - before[p]] }).to eq(0 => 25, 1 => 25)

      resume_connector(connector)
      wait_for_group_to_catch_up
    end
  end

  it "seeds assigned partitions MM2 hasn't committed, so their lag shows (earliest)" do
    create_paused_connector
    produce(topic, 50, partitions: PARTITIONS)

    bridge do
      wait_until("the group to be seeded at the start of each partition") { committed == { 0 => 0, 1 => 0 } }

      resume_connector(connector)
      wait_for_group_to_catch_up
    end
  end

  it "doesn't seed partitions when the connector resets to latest" do
    create_paused_connector("source.consumer.auto.offset.reset" => "latest")
    produce(topic, 50, partitions: PARTITIONS)

    bridge do
      sleep 3 # several passes
      expect(committed).to eq(0 => nil, 1 => nil)

      resume_connector(connector)
      produce(topic, 10, partitions: PARTITIONS)
      wait_for_group_to_catch_up
    end
  end

  it "seeds partitions when MM2 starts from this group (consumer.group.id)" do
    create_paused_connector("consumer.group.id" => group)
    produce(topic, 50, partitions: PARTITIONS)

    bridge do
      wait_until("the group to be seeded at the start of each partition") { committed == { 0 => 0, 1 => 0 } }

      resume_connector(connector)
      wait_for_group_to_catch_up
    end
  end

  it "doesn't seed partitions when MM2 starts from another group (source.consumer.group.id)" do
    create_paused_connector("source.consumer.group.id" => unique("it-other-group"))
    produce(topic, 50, partitions: PARTITIONS)

    bridge do
      sleep 3 # several passes
      expect(committed).to eq(0 => nil, 1 => nil)

      resume_connector(connector)
      wait_for_group_to_catch_up
    end
  end

  it "doesn't seed without a configs topic, but still follows MM2's offsets" do
    create_paused_connector
    produce(topic, 50, partitions: PARTITIONS)

    bridge(configs_topic: nil) do
      sleep 3 # several passes
      expect(committed).to eq(0 => nil, 1 => nil)
      expect(bridge_log.string).to include("has no configs_topic")

      resume_connector(connector)
      wait_for_group_to_catch_up
    end
  end

  # The other connector keeps its offsets in its own topic (Connect also copies them to the worker's topic). A third
  # group tracks the first connector but reads the other connector's topic, where the first connector's offsets never
  # appear, so it must stay empty: each group reads its own offsets topic.
  it "syncs several groups at once, each from its own offsets topic" do
    other_topic = unique("it")
    other_connector = unique("it-mirror")
    other_group = unique("it-group")
    wrong_topic_group = unique("it-group")
    own_offsets = unique("it-offsets")
    create_topic(other_topic, partitions: PARTITIONS)
    produce(topic, 100, partitions: PARTITIONS)
    produce(other_topic, 100, partitions: PARTITIONS)
    create_connector(connector, topic)
    create_connector(other_connector, other_topic, "offsets.storage.topic" => own_offsets)
    wait_until("Connect to create #{own_offsets}") { topic_exists?(Stack::TARGET, own_offsets) }

    groups = [
      { name: group, connector: connector },
      { name: other_group, connector: other_connector, offsets_topic: own_offsets },
      { name: wrong_topic_group, connector: connector, offsets_topic: own_offsets, configs_topic: nil },
    ]
    run_bridge(groups) do
      wait_for_group_to_catch_up
      wait_until("#{other_group} to catch up with the source") do
        committed_offsets(other_group, other_topic, partitions: PARTITIONS) == end_offsets(other_topic, partitions: PARTITIONS)
      end
      expect(committed_offsets(wrong_topic_group, topic, partitions: PARTITIONS)).to eq(0 => nil, 1 => nil)
    end
  ensure
    delete_connector(other_connector)
  end

  it "keeps syncing other groups while a topic can't be read, and retries it every pass" do
    missing = unique("it-missing-offsets")
    produce(topic, 100, partitions: PARTITIONS)
    create_connector(connector, topic)

    run_bridge([{ name: group, connector: connector },
                { name: unique("it-group"), connector: connector, offsets_topic: missing }]) do
      wait_for_group_to_catch_up
      wait_until("repeated errors about #{missing}") do
        bridge_log.string.scan(/ERROR.*failed to read #{missing}/).size >= 2
      end
    end
  end

  it "stops on the first error when halt_on_error is set" do
    groups = [{ name: group, connector: connector, offsets_topic: unique("it-missing-offsets") }]
    Rdkafka::Config.logger = MM2LagBridge::LibrdkafkaLogger.new(Logger.new(bridge_log))
    app = MM2LagBridge::App.new(bridge_config(groups, halt_on_error: true), logger: Logger.new(bridge_log))

    expect { Timeout.timeout(Stack::TIMEOUT) { app.run } }.to raise_error(MM2LagBridge::Halt, /failed to read/)
  end

  it "leaves the group alone when MM2's offsets are reset" do
    produce(topic, 100, partitions: PARTITIONS)
    create_connector(connector, topic)

    bridge do
      wait_for_group_to_catch_up
      before = committed

      stop_connector(connector)
      wait_for_connector(connector, "STOPPED")
      reset_connector_offsets(connector)
      sleep 3 # several passes after the reset

      expect(committed).to eq(before)
      expect(bridge_log.string).not_to include("ERROR")
    end
  end

  it "warns and keeps going while the group has an active member, then catches up once it leaves" do
    produce(topic, 100, partitions: PARTITIONS)
    create_connector(connector, topic)
    member = Rdkafka::Config.new("bootstrap.servers" => Stack::SOURCE, "group.id" => group,
                                 "enable.auto.commit" => false).consumer
    member.subscribe(topic)
    wait_until("the member to join the group") { member.poll(200) || !member.assignment.empty? }

    bridge do
      wait_until("a warning about the active member") { bridge_log.string.include?("#{group} on source has active members") }
      expect(bridge_log.string).not_to include("ERROR")
      expect(committed.values).to all(be_nil)

      member.close
      wait_for_group_to_catch_up
    end
  ensure
    member&.close
  end
end
