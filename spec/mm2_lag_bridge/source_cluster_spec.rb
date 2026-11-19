# frozen_string_literal: true

RSpec.describe MM2LagBridge::SourceCluster do
  # Stands in for the consumer librdkafka uses to read a group's committed offsets.
  let(:consumer_class) do
    Class.new do
      attr_reader :group, :closed

      def initialize(group, committed)
        @group = group
        @committed = committed
      end

      def committed(list, _timeout_ms)
        result = Rdkafka::Consumer::TopicPartitionList.new
        list.to_h.each do |topic, partitions|
          result.add_topic_and_partitions_with_offsets(topic, partitions.to_h { |p| [p.partition, @committed[[topic, p.partition]]] })
        end
        result
      end

      def query_watermark_offsets(_topic, partition, _timeout_ms)
        [partition, partition + 100]
      end

      def close
        @closed = true
      end
    end
  end
  let(:consumers) { [] }
  let(:cluster) do
    described_class.new(lambda do |group|
      consumer_class.new(group, { ["orders", 0] => 41 }).tap { |consumer| consumers << consumer }
    end)
  end

  def p(topic, partition)
    MM2LagBridge::OffsetStore::SourcePartition.new(topic, partition)
  end

  it "returns committed offsets for the partitions that have them" do
    expect(cluster.committed("mm2-group", [p("orders", 0), p("orders", 1)])).to eq(p("orders", 0) => 41)
  end

  it "uses one consumer per group, reused across calls" do
    cluster.committed("a", [p("orders", 0)])
    cluster.committed("a", [p("orders", 1)])
    cluster.committed("b", [p("orders", 0)])

    expect(consumers.map(&:group)).to eq(%w[a b])
  end

  it "reads watermarks" do
    expect(cluster.watermarks(p("orders", 3))).to eq([3, 103])
  end

  it "closes every consumer" do
    cluster.committed("a", [p("orders", 0)])
    cluster.watermarks(p("orders", 0))
    cluster.close

    expect(consumers).to all(have_attributes(closed: true))
  end
end
