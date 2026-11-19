# frozen_string_literal: true

require "mm2_lag_bridge"
require_relative "support/fakes"

RSpec.configure do |config|
  config.disable_monkey_patching!
  config.order = :random
  # Integration specs need the docker compose stack; run them with `bundle exec rspec --tag integration`.
  config.filter_run_excluding :integration
end
