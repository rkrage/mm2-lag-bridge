# frozen_string_literal: true

require "logger"

module Mm2CgSync
  # Keeps each connector's consumer group in step with the offsets MM2 has committed to Kafka Connect.
  class Syncer
    def initialize(reader:, store:, connectors:, committers:, logger: Logger.new($stdout))
      @reader = reader
      @store = store
      @connectors = connectors
      @committers = committers # group => GroupCommitter
      @logger = logger
      @committed = Hash.new { |hash, group| hash[group] = {} }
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

    # Reads new offsets, then commits any that changed. The first pass reads the whole offsets topic first.
    def sync(max_seconds:)
      if @caught_up
        @reader.read(max_seconds: max_seconds) { |key, value| @store.apply(key, value) }
      else
        @reader.catch_up { |key, value| @store.apply(key, value) }
        @caught_up = true
      end

      @connectors.each { |connector| sync_connector(connector) }
    end

    private

    def sync_connector(connector)
      group = connector.group
      changed = @store.group_offsets(connector.name).reject { |source, offset| @committed[group][source] == offset }
      return if changed.empty?

      @committers.fetch(group).commit(group, changed)
      @committed[group].merge!(changed)
      @logger.info("committed #{changed.size} partition(s) to #{group}")
    rescue StandardError => e
      @logger.error("failed to sync #{connector.name} to #{group}: #{e.class}: #{e.message}")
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
