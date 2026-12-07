# frozen_string_literal: true

require_relative "mm2_lag_bridge/version"

module MM2LagBridge
  # Raised on the first error when halt_on_error is set, to stop the process.
  class Halt < StandardError; end
end

require_relative "mm2_lag_bridge/offset_store"
require_relative "mm2_lag_bridge/configs_store"
require_relative "mm2_lag_bridge/config"
require_relative "mm2_lag_bridge/librdkafka_logger"
require_relative "mm2_lag_bridge/topic_reader"
require_relative "mm2_lag_bridge/connect_topic"
require_relative "mm2_lag_bridge/group_committer"
require_relative "mm2_lag_bridge/source_cluster"
require_relative "mm2_lag_bridge/seeder"
require_relative "mm2_lag_bridge/group_sync"
require_relative "mm2_lag_bridge/syncer"
require_relative "mm2_lag_bridge/app"
