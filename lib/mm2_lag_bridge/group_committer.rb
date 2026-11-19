# frozen_string_literal: true

require "rdkafka"

module MM2LagBridge
  # Commits offsets to a consumer group on one cluster. The group must have no active members, which holds for MM2's
  # groups since MM2 never joins them.
  class GroupCommitter
    class Error < StandardError; end

    # The group has active members, so the broker rejects commits from outside it ("unknown member").
    class GroupNotEmpty < Error; end

    NOT_EMPTY = :unknown_member_id

    TIMEOUT_MS = 30_000

    def self.connect(kafka)
      new(Rdkafka::Config.new(kafka).admin)
    end

    def initialize(admin)
      @admin = admin
    end

    # offsets: { OffsetStore::SourcePartition => next offset to read }
    def commit(group, offsets)
      list = Rdkafka::Consumer::TopicPartitionList.new
      offsets.group_by { |source, _| source.topic }.each do |topic, entries|
        list.add_topic_and_partitions_with_offsets(topic, entries.to_h { |source, offset| [source.partition, offset] })
      end

      report = begin
        @admin.alter_consumer_group_offsets(group, list).wait(max_wait_timeout_ms: TIMEOUT_MS)
      rescue Rdkafka::RdkafkaError => e
        raise GroupNotEmpty, "#{group} has active members" if e.code == NOT_EMPTY

        raise
      end

      failed = report.partitions.select { |partition| partition[:error] }
      return if failed.empty?
      raise GroupNotEmpty, "#{group} has active members" if failed.any? { |p| p[:error].code == NOT_EMPTY }

      details = failed.map { |p| "#{p[:topic]}-#{p[:partition]}: #{p[:error].message}" }.join(", ")
      raise Error, "failed to commit to #{group}: #{details}"
    end

    def close
      @admin.close
    end
  end
end
