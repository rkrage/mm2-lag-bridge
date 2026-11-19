# frozen_string_literal: true

require "json"

module MM2LagBridge
  # Latest MirrorMaker 2 offset per source partition, built from Kafka Connect's offsets topic.
  #
  # MirrorSourceConnector writes records like:
  #   key:   ["<connector name>", {"cluster": "<source alias>", "topic": "orders", "partition": 3}]
  #   value: {"offset": 41}   (the last source offset written to the target; null when offsets are reset)
  class OffsetStore
    SourcePartition = Struct.new(:topic, :partition)

    def initialize
      @offsets = Hash.new { |hash, connector| hash[connector] = {} }
    end

    # Applies one offsets-topic record. Records from other connectors' formats are ignored.
    def apply(key, value)
      connector, source = parse_key(key)
      return unless connector

      offset = parse_offset(value)
      if offset
        @offsets[connector][source] = offset
      else
        @offsets[connector].delete(source)
      end
    end

    # Consumer group offsets for a connector: the next offset to read, so last mirrored + 1.
    def group_offsets(connector)
      @offsets.fetch(connector, {}).transform_values { |offset| offset + 1 }
    end

    private

    def parse_key(key)
      connector, partition = JSON.parse(key.to_s)
      return unless connector.is_a?(String) && partition.is_a?(Hash)

      topic = partition["topic"]
      number = partition["partition"]
      return unless topic.is_a?(String) && number.is_a?(Integer)

      [connector, SourcePartition.new(topic, number)]
    rescue JSON::ParserError
      nil
    end

    def parse_offset(value)
      return if value.nil?

      offset = JSON.parse(value)
      offset["offset"] if offset.is_a?(Hash) && offset["offset"].is_a?(Integer)
    rescue JSON::ParserError
      nil
    end
  end
end
