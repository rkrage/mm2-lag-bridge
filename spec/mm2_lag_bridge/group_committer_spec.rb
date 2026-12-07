# frozen_string_literal: true

RSpec.describe MM2LagBridge::GroupCommitter do
  # Stands in for the consumer that commits for one group: records commits, or raises `error`.
  let(:consumer_class) do
    Class.new do
      attr_reader :group, :commits, :closed

      def initialize(group, error)
        @group = group
        @error = error
        @commits = []
      end

      def commit(list, async)
        raise @error if @error

        @commits << [list.to_h.transform_values { |partitions| partitions.to_h { |p| [p.partition, p.offset] } }, async]
      end

      def close
        @closed = true
      end
    end
  end
  let(:consumers) { [] }

  def committer(error: nil)
    described_class.new(->(group) { consumer_class.new(group, error).tap { |consumer| consumers << consumer } })
  end

  def source(topic, partition)
    MM2LagBridge::OffsetStore::SourcePartition.new(topic, partition)
  end

  it "commits offsets grouped by topic, synchronously, from a consumer for the group" do
    committer.commit("mm2-group", source("orders", 0) => 42, source("orders", 1) => 7, source("users", 0) => 3)

    expect(consumers.map(&:group)).to eq(["mm2-group"])
    expect(consumers.first.commits).to eq([[{ "orders" => { 0 => 42, 1 => 7 }, "users" => { 0 => 3 } }, false]])
  end

  it "uses one consumer per group, reused across commits, and closes them all" do
    committer = committer()
    committer.commit("a", source("orders", 0) => 1)
    committer.commit("a", source("orders", 0) => 2)
    committer.commit("b", source("orders", 0) => 1)
    committer.close

    expect(consumers.map(&:group)).to eq(%w[a b])
    expect(consumers).to all(have_attributes(closed: true))
  end

  it "raises GroupNotEmpty when the group has active members" do
    expect { committer(error: Rdkafka::RdkafkaError.new(25)).commit("mm2-group", source("orders", 0) => 1) }
      .to raise_error(MM2LagBridge::GroupCommitter::GroupNotEmpty, /mm2-group has active members/)
  end

  it "lets other errors through" do
    expect { committer(error: Rdkafka::RdkafkaError.new(16)).commit("mm2-group", source("orders", 0) => 1) }
      .to raise_error(Rdkafka::RdkafkaError) { |e| expect(e.code).to eq(:not_coordinator) }
  end
end
