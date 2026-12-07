# frozen_string_literal: true

require "logger"

module MM2LagBridge
  # Passes librdkafka's log lines (Rdkafka::Config.logger) to a logger at WARN at most. librdkafka logs every failed
  # connection attempt as an error, many a second while a cluster is down, which would bury mm2-lag-bridge's own
  # errors. This keeps ERROR for those, and the details (e.g. why authentication failed) are still logged.
  class LibrdkafkaLogger
    def initialize(logger)
      @logger = logger
    end

    def add(severity, message = nil, &block)
      @logger.add([severity, Logger::WARN].min, message, &block)
    end

    # rdkafka-ruby reports exceptions raised in its callbacks this way. Those are real failures, so they stay errors.
    def error(message = nil, &block)
      @logger.error(message, &block)
    end
  end
end
