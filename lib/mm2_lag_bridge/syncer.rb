# frozen_string_literal: true

require "logger"
require "set"

module MM2LagBridge
  # Keeps each connector's consumer group in step with the offsets MM2 has committed to Kafka Connect, and seeds a
  # starting offset for assigned partitions MM2 hasn't committed yet.
  class Syncer
    def initialize(offsets_reader:, configs_reader:, connectors:, committers:, seeders:, logger: Logger.new($stdout))
      @readers = { offsets_reader => OffsetStore.new, configs_reader => ConfigsStore.new }
      @offsets, @configs = @readers.values
      @connectors = connectors
      @committers = committers # group => GroupCommitter
      @seeders = seeders # group => Seeder
      @logger = logger
      @committed = Hash.new { |hash, group| hash[group] = {} }
      @has_offset = Hash.new { |hash, group| hash[group] = Set.new }
      @caught_up = false
      @running = true
    end

    # Syncs every interval_seconds until stopped.
    def run(interval_seconds:)
      while @running
        started = monotonic
        begin
          sync(max_seconds: interval_seconds)
        rescue StandardError => e
          @logger.error("sync failed: #{e.class}: #{e.message}")
        end
        sleep_until(started + interval_seconds)
      end
    end

    def stop
      @running = false
    end

    # Reads new records from both Connect topics (the whole topics on the first pass), then syncs every connector.
    def sync(max_seconds:)
      @readers.each do |reader, store|
        if @caught_up
          reader.read(max_seconds: max_seconds) { |key, value| store.apply(key, value) }
        else
          reader.catch_up { |key, value| store.apply(key, value) }
        end
      end
      @caught_up = true

      @connectors.each do |connector|
        commit_offsets(connector)
        seed_missing(connector)
      end
    end

    private

    def commit_offsets(connector)
      group = connector.group
      changed = @offsets.group_offsets(connector.name).reject { |source, offset| @committed[group][source] == offset }
      return if changed.empty?

      @committers.fetch(group).commit(group, changed)
      @committed[group].merge!(changed)
      @has_offset[group].merge(changed.keys)
      @logger.info("committed #{changed.size} partition(s) to #{group}")
    rescue GroupCommitter::GroupNotEmpty
      warn_not_empty(group)
    rescue StandardError => e
      log_failure("failed to sync #{connector.name} to #{group}", e)
    end

    # Partitions with MM2 offsets are left to commit_offsets, even if their last commit failed.
    def seed_missing(connector)
      group = connector.group
      missing = @configs.assigned_partitions(connector.name) - @has_offset[group] -
                @offsets.group_offsets(connector.name).keys
      return if missing.empty?

      found = @seeders.fetch(group).seed(
        group: group, partitions: missing,
        reset_policy: @configs.reset_policy(connector.name), start_group: @configs.start_group(connector.name)
      )
      @has_offset[group].merge(found.keys)
      @logger.info("#{found.size} assigned partition(s) without MM2 offsets now have a starting offset in #{group}")
    rescue GroupCommitter::GroupNotEmpty
      warn_not_empty(group)
    rescue StandardError => e
      log_failure("failed to seed #{group}", e)
    end

    def warn_not_empty(group)
      @logger.warn("#{group} has active members, so its offsets can't be set from outside it; retrying next pass. " \
                   "Use a group that nothing consumes from.")
    end

    # A group coordinator that isn't ready yet (e.g. on a cluster that has never had a group) is expected and temporary.
    def log_failure(message, error)
      if error.is_a?(Rdkafka::RdkafkaError) && GroupCommitter::COORDINATOR_NOT_READY.include?(error.code)
        @logger.warn("#{message}: the group coordinator isn't ready yet (#{error.code}); retrying next pass")
      else
        @logger.error("#{message}: #{error.class}: #{error.message}")
      end
    end

    # Sleeps in short steps so stop takes effect quickly.
    def sleep_until(deadline)
      while @running && (remaining = deadline - monotonic).positive?
        sleep([remaining, 0.2].min)
      end
    end

    def monotonic
      Process.clock_gettime(Process::CLOCK_MONOTONIC)
    end
  end
end
