# frozen_string_literal: true

require "logger"

module MM2LagBridge
  # Builds the Kafka clients and the syncer for a config. Clients are shared: one per Connect topic, and one committer
  # and source client per cluster. Connect topics are connected to on the first pass, not here, so a cluster that's
  # down is retried rather than stopping the process from starting.
  class App
    def initialize(config, logger: Logger.new($stdout))
      @config = config
      @topics = {} # [cluster, topic] => ConnectTopic
      @committers = Hash.new { |committers, cluster| committers[cluster] = GroupCommitter.connect(config.clusters.fetch(cluster)) }
      @sources = Hash.new { |sources, cluster| sources[cluster] = SourceCluster.connect(config.clusters.fetch(cluster)) }

      groups = config.consumer_groups.map { |group| group_sync(group, logger) }
      @syncer = Syncer.new(topics: @topics.values, groups: groups, logger: logger, halt_on_error: config.halt_on_error)
    end

    # Syncs until stop is called (or until an error, with halt_on_error), then closes every client.
    def run
      @syncer.run(interval_seconds: @config.interval_seconds)
    ensure
      close
    end

    def stop
      @syncer.stop
    end

    private

    def group_sync(group, logger)
      unless group.configs_topic
        logger.info("#{group.name} on #{group.cluster} has no configs_topic, so partitions MM2 hasn't committed yet " \
                    "won't show up in lag tools")
      end

      GroupSync.new(
        group: group,
        offsets: topic(group.connect_cluster, group.offsets_topic, OffsetStore),
        configs: group.configs_topic && topic(group.connect_cluster, group.configs_topic, ConfigsStore),
        committer: @committers[group.cluster],
        seeder: Seeder.new(source: @sources[group.cluster], committer: @committers[group.cluster]),
        logger: logger,
        halt_on_error: @config.halt_on_error
      )
    end

    # The Connect topic, shared by every group that reads it.
    def topic(cluster, name, store_class)
      @topics[[cluster, name]] ||= ConnectTopic.new(
        label: "#{name} on #{cluster}", store_class: store_class,
        connect: -> { TopicReader.connect(@config.clusters.fetch(cluster), name) }
      )
    end

    def close
      @topics.each_value(&:close)
      [@committers, @sources].each { |clients| clients.each_value(&:close) }
    end
  end
end
