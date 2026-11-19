# frozen_string_literal: true

module Fakes
  Message = Struct.new(:partition, :offset, :key, :payload, keyword_init: true)

  # Stands in for an assigned Rdkafka::Consumer: hands out queued messages, then nil.
  class Consumer
    attr_reader :assignment, :closed

    def initialize(messages: [], watermarks: {}, positions: {}, topic: "offsets")
      @messages = messages.dup
      @watermarks = watermarks
      @positions = positions
      @topic = topic
    end

    def assign(list)
      @assignment = list
    end

    def poll(_timeout_ms)
      @messages.shift
    end

    def query_watermark_offsets(_topic, partition)
      [0, @watermarks.fetch(partition, 0)]
    end

    def position
      list = Rdkafka::Consumer::TopicPartitionList.new
      list.add_topic_and_partitions_with_offsets(@topic, @positions)
      list
    end

    def close
      @closed = true
    end
  end

  # Stands in for Rdkafka::Admin#alter_consumer_group_offsets.
  class Admin
    Report = Struct.new(:partitions)
    Handle = Struct.new(:report, :error) do
      def wait(**)
        raise error if error

        report
      end
    end

    attr_reader :calls

    # errors: { [topic, partition] => RdkafkaError } per partition; raise: an error for the whole request
    def initialize(errors: {}, raise: nil)
      @errors = errors
      @raise = raise
      @calls = []
    end

    def alter_consumer_group_offsets(group, list)
      @calls << [group, list.to_h.transform_values { |partitions| partitions.to_h { |p| [p.partition, p.offset] } }]
      partitions = list.to_h.flat_map do |topic, entries|
        entries.map do |p|
          { topic: topic, partition: p.partition, offset: p.offset, error: @errors[[topic, p.partition]] }
        end
      end
      Handle.new(Report.new(partitions), @raise)
    end
  end

  # Records commits instead of talking to Kafka.
  class Committer
    attr_reader :commits

    def initialize(fail_times: 0, error: RuntimeError.new("broker unavailable"))
      @commits = []
      @fail_times = fail_times
      @error = error
    end

    def commit(group, offsets)
      if @fail_times.positive?
        @fail_times -= 1
        raise @error
      end
      @commits << [group, offsets.to_h { |source, offset| [[source.topic, source.partition], offset] }]
    end
  end

  # Stands in for SourceCluster: fixed committed offsets per group and watermarks per partition.
  class Source
    def initialize(committed: {}, watermarks: {})
      @committed = committed
      @watermarks = watermarks
    end

    def committed(group, partitions)
      @committed.fetch(group, {}).slice(*partitions)
    end

    def watermarks(partition)
      @watermarks.fetch(partition)
    end
  end

  # Replays a list of [key, value] records, the first pass via catch_up and later ones via read.
  class Reader
    attr_reader :reads

    def initialize(*batches)
      @batches = batches
      @reads = []
    end

    def catch_up(&block)
      @reads << :catch_up
      (@batches.shift || []).each { |key, value| block.call(key, value) }
    end

    def read(max_seconds:, &block)
      @reads << max_seconds
      (@batches.shift || []).each { |key, value| block.call(key, value) }
    end
  end
end
