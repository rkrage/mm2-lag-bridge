# frozen_string_literal: true

require "erb"
require "yaml"

module MM2LagBridge
  # Settings from a YAML file (rendered with ERB first, so secrets can come from the environment):
  #
  #   interval_seconds: 10
  #   halt_on_error: false                      # exit on the first error, rather than log it and retry next pass
  #   clusters:                                 # librdkafka settings for each cluster, by name
  #     source:
  #       bootstrap.servers: source:9092
  #     target:
  #       bootstrap.servers: target:9092
  #   consumer_groups:
  #     - name: mm2-source-to-target            # the group to keep in step with MM2
  #       cluster: source                       # the cluster it's on: the connector's source
  #       kafka_connect:
  #         cluster: target                     # the cluster the connector's Kafka Connect topics are on
  #         connector_name: MirrorSourceConnector
  #         offsets_topic: mm2-offsets.source.internal
  #         configs_topic: mm2-configs.source.internal   # optional; without it, nothing is seeded
  #
  # Cluster settings are passed to librdkafka as-is, so any security setup it supports works.
  class Config
    class Error < StandardError; end

    # cluster and connect_cluster are names of entries in Config#clusters. configs_topic may be nil.
    ConsumerGroup = Struct.new(:name, :cluster, :connect_cluster, :connector_name, :offsets_topic, :configs_topic,
                               keyword_init: true)

    DEFAULT_INTERVAL_SECONDS = 10

    # clusters: { name => librdkafka settings }
    attr_reader :interval_seconds, :halt_on_error, :clusters, :consumer_groups

    def self.load(path)
      new(YAML.safe_load(ERB.new(File.read(path)).result))
    end

    def initialize(settings)
      raise Error, "config must be a mapping" unless settings.is_a?(Hash)

      @interval_seconds = settings.fetch("interval_seconds", DEFAULT_INTERVAL_SECONDS)
      raise Error, "interval_seconds must be a positive number" unless @interval_seconds.is_a?(Numeric) && @interval_seconds.positive?

      @halt_on_error = settings.fetch("halt_on_error", false)
      raise Error, "halt_on_error must be true or false" unless [true, false].include?(@halt_on_error)

      @clusters = build_clusters(settings["clusters"])
      @consumer_groups = build_consumer_groups(settings["consumer_groups"])
    end

    private

    def build_clusters(clusters)
      raise Error, "clusters must be a mapping of names to librdkafka settings" unless clusters.is_a?(Hash) && !clusters.empty?

      clusters.each do |name, settings|
        raise Error, "clusters.#{name} must be a mapping of librdkafka settings" unless settings.is_a?(Hash)
        raise Error, "clusters.#{name} needs bootstrap.servers" unless settings["bootstrap.servers"]
      end
    end

    def build_consumer_groups(entries)
      raise Error, "consumer_groups must be a non-empty list" unless entries.is_a?(Array) && !entries.empty?

      groups = entries.each_with_index.map { |entry, i| consumer_group(entry, "consumer_groups[#{i}]") }

      repeated = groups.group_by { |group| [group.cluster, group.name] }.select { |_, same| same.size > 1 }.keys
      repeated.each { |cluster, name| raise Error, "consumer group #{name} on #{cluster} is listed more than once" }

      groups
    end

    def consumer_group(entry, key)
      raise Error, "#{key} must be a mapping" unless entry.is_a?(Hash)

      connect = entry["kafka_connect"]
      raise Error, "#{key}.kafka_connect must be a mapping" unless connect.is_a?(Hash)

      ConsumerGroup.new(
        name: string(entry["name"], "#{key}.name"),
        cluster: cluster(entry["cluster"], "#{key}.cluster"),
        connect_cluster: cluster(connect["cluster"], "#{key}.kafka_connect.cluster"),
        connector_name: string(connect["connector_name"], "#{key}.kafka_connect.connector_name"),
        offsets_topic: string(connect["offsets_topic"], "#{key}.kafka_connect.offsets_topic"),
        configs_topic: connect["configs_topic"] && string(connect["configs_topic"], "#{key}.kafka_connect.configs_topic")
      )
    end

    # A cluster name, checked against clusters.
    def cluster(value, key)
      name = string(value, key)
      raise Error, "#{key} names an unknown cluster #{name.inspect}" unless @clusters.key?(name)

      name
    end

    def string(value, key)
      raise Error, "#{key} is required" unless value.is_a?(String) && !value.empty?

      value
    end
  end
end
