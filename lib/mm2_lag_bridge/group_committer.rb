# frozen_string_literal: true

require "rdkafka"

module MM2LagBridge
  # Commits offsets to consumer groups on one cluster, from a consumer that never joins them. Kafka accepts that while
  # the group has no active members, which holds for MM2's groups since MM2 never joins them.
  #
  # It uses consumers rather than an admin client because rdkafka's Admin#close hangs for as long as a request to an
  # unreachable cluster is pending, and consumers close promptly.
  class GroupCommitter
    class Error < StandardError; end

    # The group has active members, so the broker rejects commits from outside it ("unknown member").
    class GroupNotEmpty < Error; end

    NOT_EMPTY = :unknown_member_id

    # The group's coordinator isn't available yet. Brokers set coordinators up on demand, so it's temporary.
    COORDINATOR_NOT_READY = %i[not_coordinator coordinator_not_available coordinator_load_in_progress].freeze

    def self.connect(kafka)
      new(lambda do |group|
        Rdkafka::Config.new(kafka.merge(
          "group.id" => group, "enable.auto.commit" => false, "enable.auto.offset.store" => false
        )).consumer
      end)
    end

    # consumer_for: group id -> consumer. librdkafka commits for the consumer's own group, so there's one per group.
    def initialize(consumer_for)
      @consumer_for = consumer_for
      @consumers = {}
    end

    # offsets: { OffsetStore::SourcePartition => next offset to read }
    def commit(group, offsets)
      list = Rdkafka::Consumer::TopicPartitionList.new
      offsets.group_by { |source, _| source.topic }.each do |topic, entries|
        list.add_topic_and_partitions_with_offsets(topic, entries.to_h { |source, offset| [source.partition, offset] })
      end

      (@consumers[group] ||= @consumer_for.call(group)).commit(list, false)
    rescue Rdkafka::RdkafkaError => e
      raise GroupNotEmpty, "#{group} has active members" if e.code == NOT_EMPTY

      raise
    end

    def close
      @consumers.each_value(&:close)
    end
  end
end
