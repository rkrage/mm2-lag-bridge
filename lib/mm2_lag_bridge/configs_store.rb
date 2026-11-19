# frozen_string_literal: true

require "json"
require "set"

module MM2LagBridge
  # What each connector is set up to do, built from Kafka Connect's configs topic:
  #
  #   connector-<name>   {"properties": {...}}                                        connector config
  #   task-<name>-<n>    {"properties": {..., "task.assigned.partitions": "orders-0,orders-2"}}
  #   commit-<name>      {"tasks": 2}                                                 makes tasks 0..1 current
  #
  # Task configs only count once a commit record follows them, the same rule Connect itself uses.
  class ConfigsStore
    def initialize
      @connectors = {}
      @tasks = Hash.new { |hash, name| hash[name] = {} }
      @assignments = {}
    end

    def apply(key, value)
      case key.to_s
      when /\Aconnector-(.+)\z/ then apply_connector(Regexp.last_match(1), properties(value))
      when /\Atask-(.+)-(\d+)\z/ then @tasks[Regexp.last_match(1)][Regexp.last_match(2).to_i] = properties(value)
      when /\Acommit-(.+)\z/ then apply_commit(Regexp.last_match(1), value)
      end
    end

    # Source partitions the connector's tasks are currently assigned.
    def assigned_partitions(name)
      @assignments.fetch(name, Set.new)
    end

    # Where MM2 starts a partition it has no offset for, unless start_group has one: the source consumer's
    # auto.offset.reset, which MM2 defaults to earliest.
    def reset_policy(name)
      settings = @connectors.fetch(name, {})
      settings["source.consumer.auto.offset.reset"] || settings["consumer.auto.offset.reset"] || "earliest"
    end

    # The group MM2's source consumer starts from when it has no offset (source.consumer.group.id), if any.
    def start_group(name)
      settings = @connectors.fetch(name, {})
      settings["source.consumer.group.id"] || settings["consumer.group.id"]
    end

    private

    def apply_connector(name, settings)
      if settings
        @connectors[name] = settings
      else
        @connectors.delete(name)
        @tasks.delete(name)
        @assignments.delete(name)
      end
    end

    def apply_commit(name, value)
      count = JSON.parse(value.to_s)["tasks"]
      return unless count.is_a?(Integer)

      @assignments[name] = (0...count).flat_map { |task| partitions(@tasks[name][task]) }.to_set
    rescue JSON::ParserError
      nil
    end

    def properties(value)
      return if value.nil?

      settings = JSON.parse(value)["properties"]
      settings if settings.is_a?(Hash)
    rescue JSON::ParserError
      nil
    end

    def partitions(task)
      task.to_h.fetch("task.assigned.partitions", "").split(",").map do |entry|
        topic, _, partition = entry.rpartition("-")
        OffsetStore::SourcePartition.new(topic, Integer(partition))
      end
    end
  end
end
