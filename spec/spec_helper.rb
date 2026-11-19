# frozen_string_literal: true

require "mm2_lag_bridge"
require_relative "support/fakes"

RSpec.configure do |config|
  config.disable_monkey_patching!
  config.order = :random
end
