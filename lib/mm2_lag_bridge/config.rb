# frozen_string_literal: true

require "erb"
require "yaml"

module Mm2LagBridge
  # Settings from a YAML file (rendered with ERB first, so secrets can come from the environment):
  #
  #   interval_seconds: 10
  #   connect:                                    # the Kafka Connect cluster running MirrorSourceConnector
  #     offsets_topic: mm2-offsets.source.internal
  #     configs_topic: mm2-configs.source.internal
  #     kafka:                                    # librdkafka config for the cluster those topics live on
  #       bootstrap.servers: target:9092
  #   connectors:
  #     - name: MirrorSourceConnector             # connector name, as in the offsets topic
  #       group: mm2-source-to-target             # consumer group to commit to, on the source cluster
  #       source:                                 # librdkafka config for the source cluster
  #         bootstrap.servers: source:9092
  #
  # Cluster settings are passed to librdkafka as-is, so any security setup it supports works.
  class Config
    class Error < StandardError; end

    Connector = Struct.new(:name, :group, :source_kafka, keyword_init: true)

    DEFAULT_INTERVAL_SECONDS = 10

    attr_reader :interval_seconds, :offsets_topic, :configs_topic, :connect_kafka, :connectors

    def self.load(path)
      new(YAML.safe_load(ERB.new(File.read(path)).result))
    end

    def initialize(settings)
      raise Error, "config must be a mapping" unless settings.is_a?(Hash)

      @interval_seconds = settings.fetch("interval_seconds", DEFAULT_INTERVAL_SECONDS)
      raise Error, "interval_seconds must be a positive number" unless @interval_seconds.is_a?(Numeric) && @interval_seconds.positive?

      connect = settings["connect"]
      raise Error, "connect must be a mapping" unless connect.is_a?(Hash)

      @offsets_topic = string(connect["offsets_topic"], "connect.offsets_topic")
      @configs_topic = string(connect["configs_topic"], "connect.configs_topic")
      @connect_kafka = kafka(connect["kafka"], "connect.kafka")
      @connectors = build_connectors(settings["connectors"])
    end

    private

    def build_connectors(entries)
      raise Error, "connectors must be a non-empty list" unless entries.is_a?(Array) && !entries.empty?

      connectors = entries.each_with_index.map do |entry, i|
        raise Error, "connectors[#{i}] must be a mapping" unless entry.is_a?(Hash)

        Connector.new(
          name: string(entry["name"], "connectors[#{i}].name"),
          group: string(entry["group"], "connectors[#{i}].group"),
          source_kafka: kafka(entry["source"], "connectors[#{i}].source")
        )
      end

      duplicates = connectors.map(&:group).tally.select { |_, count| count > 1 }.keys
      raise Error, "each connector needs its own group (shared: #{duplicates.join(', ')})" unless duplicates.empty?

      connectors
    end

    def string(value, name)
      raise Error, "#{name} is required" unless value.is_a?(String) && !value.empty?

      value
    end

    def kafka(value, name)
      raise Error, "#{name} must be a mapping of librdkafka settings" unless value.is_a?(Hash)
      raise Error, "#{name} needs bootstrap.servers" unless value["bootstrap.servers"]

      value
    end
  end
end
