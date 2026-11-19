# frozen_string_literal: true

require "logger"

module MM2LagBridge
  # Builds the Kafka clients and the syncer for a config.
  class App
    def initialize(config, logger: Logger.new($stdout))
      @config = config
      @readers = [config.offsets_topic, config.configs_topic].map do |topic|
        TopicReader.connect(config.connect_kafka, topic)
      end
      @committers = config.connectors.to_h { |c| [c.group, GroupCommitter.connect(c.source_kafka)] }
      @sources = config.connectors.to_h { |c| [c.group, SourceCluster.connect(c.source_kafka)] }
      seeders = @committers.to_h do |group, committer|
        [group, Seeder.new(source: @sources[group], committer: committer)]
      end
      @syncer = Syncer.new(
        offsets_reader: @readers[0], configs_reader: @readers[1], connectors: config.connectors,
        committers: @committers, seeders: seeders, logger: logger
      )
    end

    # Syncs until stop is called, then closes every client.
    def run
      @syncer.run(interval_seconds: @config.interval_seconds)
    ensure
      close
    end

    def stop
      @syncer.stop
    end

    private

    def close
      @readers.each(&:close)
      @committers.each_value(&:close)
      @sources.each_value(&:close)
    end
  end
end
