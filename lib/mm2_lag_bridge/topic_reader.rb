# frozen_string_literal: true

require "rdkafka"

module MM2LagBridge
  # Reads one of Kafka Connect's internal topics from the beginning and follows it. Uses manual assignment, so it never
  # joins or commits to a consumer group.
  class TopicReader
    POLL_MS = 500

    def self.connect(kafka, topic)
      partitions = partition_count(kafka, topic)
      consumer = Rdkafka::Config.new(kafka.merge(
        # librdkafka needs a group id for any consumer, but this one is never joined or committed to.
        "group.id" => "mm2-lag-bridge",
        "enable.auto.commit" => false,
        "enable.auto.offset.store" => false,
        "enable.partition.eof" => false
      )).consumer
      new(consumer, topic, partitions)
    end

    # Uses a producer's metadata lookup rather than an admin client, because rdkafka's Admin#close hangs for as long as
    # a request to an unreachable cluster is pending. Auto-creation is off, so a mistyped topic isn't created.
    def self.partition_count(kafka, topic)
      producer = Rdkafka::Config.new(kafka.merge("allow.auto.create.topics" => false)).producer
      count = producer.partition_count(topic)
      raise Rdkafka::RdkafkaError.new(3, "topic #{topic} not found") unless count.positive?

      count
    ensure
      producer&.close
    end

    def initialize(consumer, topic, partitions)
      @consumer = consumer
      @topic = topic
      @partitions = partitions

      assignment = Rdkafka::Consumer::TopicPartitionList.new
      assignment.add_topic_and_partitions_with_offsets(
        topic, Array.new(partitions) { |p| [p, Rdkafka::Bindings::RD_KAFKA_OFFSET_BEGINNING] }.to_h
      )
      @consumer.assign(assignment)
    end

    # Yields (key, value) for every record up to each partition's current end, so the caller starts from the latest
    # offsets rather than a half-read topic.
    def catch_up
      remaining = Array.new(@partitions) { |p| [p, @consumer.query_watermark_offsets(@topic, p).last] }.to_h
      remaining.reject! { |_, high| high.zero? }
      until remaining.empty?
        message = @consumer.poll(POLL_MS)
        if message
          yield message.key, message.payload
          remaining.delete(message.partition) if message.offset + 1 >= remaining.fetch(message.partition, Float::INFINITY)
        else
          # The last offsets can be records we never see (e.g. transaction markers), so also check positions.
          positions.each { |partition, offset| remaining.delete(partition) if offset >= remaining.fetch(partition, Float::INFINITY) }
        end
      end
    end

    # Yields (key, value) for the records already fetched, until there are none left or the (monotonic) deadline
    # passes. It doesn't wait for more: librdkafka keeps fetching in the background, so they're there next time.
    def read(deadline: Float::INFINITY)
      while monotonic < deadline
        message = @consumer.poll(0) or break
        yield message.key, message.payload
      end
    end

    def close
      @consumer.close
    end

    private

    def positions
      @consumer.position.to_h.fetch(@topic, []).to_h { |p| [p.partition, p.offset.to_i] }
    end

    def monotonic
      Process.clock_gettime(Process::CLOCK_MONOTONIC)
    end
  end
end
