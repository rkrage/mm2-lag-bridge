# frozen_string_literal: true

require "logger"

module MM2LagBridge
  # Every interval, reads what's new in Kafka Connect's topics, then syncs each consumer group. A topic that can't be
  # read is logged and retried next pass; only the groups that need it wait.
  class Syncer
    # topics: ConnectTopics. groups: GroupSyncs. halt_on_error: raise Halt on the first error instead of carrying on.
    def initialize(topics:, groups:, logger: Logger.new($stdout), halt_on_error: false)
      @topics = topics
      @groups = groups
      @logger = logger
      @halt_on_error = halt_on_error
      @running = true
    end

    # Syncs every interval_seconds until stopped (or until an error, with halt_on_error).
    def run(interval_seconds:)
      while @running
        started = monotonic
        loading = @topics.any? { |topic| !topic.connected? }
        begin
          sync(deadline: started + interval_seconds)
        rescue Halt
          raise
        rescue StandardError => e
          error("sync failed: #{e.class}: #{e.message}")
        end
        warn_if_slow(monotonic - started, interval_seconds) unless loading
        sleep_until(started + interval_seconds)
      end
    end

    def stop
      @running = false
    end

    # Updates every topic until the deadline, then syncs every group whose topics are ready.
    def sync(deadline: Float::INFINITY)
      @topics.each do |topic|
        topic.update(deadline: deadline)
      rescue StandardError => e
        error("failed to read #{topic.label}: #{e.class}: #{e.message}")
      end

      @groups.each(&:sync)
    end

    private

    def error(message)
      if @halt_on_error
        @logger.error(message)
        raise Halt, message
      end

      @logger.error("#{message}; retrying next pass")
    end

    # A pass that reads a topic in full isn't held to the interval.
    def warn_if_slow(elapsed, interval_seconds)
      return if elapsed <= interval_seconds

      @logger.warn(format("syncing took %.1fs, longer than interval_seconds (%s), so groups are updated less often " \
                          "than configured", elapsed, interval_seconds))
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
