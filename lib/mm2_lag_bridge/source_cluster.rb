# frozen_string_literal: true

require "rdkafka"

module Mm2LagBridge
  # Read-only lookups on a source cluster: groups' committed offsets and partitions' watermarks.
  class SourceCluster
    TIMEOUT_MS = 30_000

    def self.connect(kafka)
      new(lambda do |group|
        Rdkafka::Config.new(kafka.merge(
          "group.id" => group, "enable.auto.commit" => false, "enable.auto.offset.store" => false
        )).consumer
      end)
    end

    # consumer_for: group id -> consumer. librdkafka reads committed offsets for the consumer's own group, so there's one
    # per group. None of them ever join or commit.
    def initialize(consumer_for)
      @consumer_for = consumer_for
      @consumers = {}
    end

    # { SourcePartition => committed offset } for the partitions that have one.
    def committed(group, partitions)
      list = Rdkafka::Consumer::TopicPartitionList.new
      partitions.group_by(&:topic).each { |topic, entries| list.add_topic(topic, entries.map(&:partition)) }

      consumer(group).committed(list, TIMEOUT_MS).to_h.each_with_object({}) do |(topic, entries), offsets|
        entries.each do |entry|
          offsets[OffsetStore::SourcePartition.new(topic, entry.partition)] = entry.offset if entry.offset
        end
      end
    end

    # [low, high]: the first offset still in the partition and the next offset to be written.
    def watermarks(partition)
      consumer(nil).query_watermark_offsets(partition.topic, partition.partition, TIMEOUT_MS)
    end

    def close
      @consumers.each_value(&:close)
    end

    private

    def consumer(group)
      @consumers[group] ||= @consumer_for.call(group || "mm2-lag-bridge")
    end
  end
end
