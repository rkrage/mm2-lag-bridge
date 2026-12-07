# frozen_string_literal: true

require "logger"
require "set"

module MM2LagBridge
  # Keeps one consumer group in step with the offsets its connector has committed to Kafka Connect. When the
  # connector's configs are available, it also seeds a starting offset for assigned partitions MM2 hasn't committed yet.
  class GroupSync
    # group: Config::ConsumerGroup. offsets, configs: ConnectTopics (configs may be nil, which skips seeding).
    # halt_on_error: raise Halt on the first error instead of carrying on.
    def initialize(group:, offsets:, configs:, committer:, seeder:, logger: Logger.new($stdout), halt_on_error: false)
      @group = group
      @offsets = offsets
      @configs = configs
      @committer = committer
      @seeder = seeder
      @logger = logger
      @halt_on_error = halt_on_error
      @label = "#{group.name} on #{group.cluster}"
      @committed = {}
      @has_offset = Set.new
    end

    # Waits until the connector's topics have been read in full, so it never acts on part of them.
    def sync
      return unless @offsets.ready?

      commit_offsets
      seed_missing if @configs&.ready?
    end

    private

    def connector = @group.connector_name

    def commit_offsets
      changed = @offsets.store.group_offsets(connector).reject { |source, offset| @committed[source] == offset }
      return if changed.empty?

      @committer.commit(@group.name, changed)
      @committed.merge!(changed)
      @has_offset.merge(changed.keys)
      @logger.info("committed #{changed.size} partition(s) to #{@label}")
    rescue Halt
      raise
    rescue StandardError => e
      log_failure("failed to sync #{connector} to #{@label}", e)
    end

    # Partitions with MM2 offsets are left to commit_offsets, even if their last commit failed.
    def seed_missing
      configs = @configs.store
      missing = configs.assigned_partitions(connector) - @has_offset - @offsets.store.group_offsets(connector).keys
      return if missing.empty?

      found = @seeder.seed(
        group: @group.name, partitions: missing,
        reset_policy: configs.reset_policy(connector), start_group: configs.start_group(connector)
      )
      @has_offset.merge(found.keys)
      @logger.info("#{found.size} assigned partition(s) without MM2 offsets now have a starting offset in #{@label}")
    rescue Halt
      raise
    rescue StandardError => e
      log_failure("failed to seed #{@label}", e)
    end

    # Active members and coordinators that aren't ready yet are expected, and retried next pass.
    def log_failure(message, error)
      if error.is_a?(GroupCommitter::GroupNotEmpty)
        @logger.warn("#{@label} has active members, so its offsets can't be set from outside it; retrying next " \
                     "pass. Use a group that nothing consumes from.")
      elsif error.is_a?(Rdkafka::RdkafkaError) && GroupCommitter::COORDINATOR_NOT_READY.include?(error.code)
        @logger.warn("#{message}: the group coordinator isn't ready yet (#{error.code}); retrying next pass")
      else
        message = "#{message}: #{error.class}: #{error.message}"
        @logger.error(message)
        raise Halt, message if @halt_on_error
      end
    end
  end
end
