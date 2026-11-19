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

  def bridge(&block)
    run_bridge({ connector => group }, &block)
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
      sleep 8 # longer than Connect's offset flush interval plus a couple of passes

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
      sleep 6 # several passes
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
      sleep 6 # several passes
      expect(committed).to eq(0 => nil, 1 => nil)

      resume_connector(connector)
      wait_for_group_to_catch_up
    end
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
      sleep 6 # several passes after the reset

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
      wait_until("a warning about the active member") { bridge_log.string.include?("#{group} has active members") }
      expect(bridge_log.string).not_to include("ERROR")
      expect(committed.values).to all(be_nil)

      member.close
      wait_for_group_to_catch_up
    end
  ensure
    member&.close
  end
end
