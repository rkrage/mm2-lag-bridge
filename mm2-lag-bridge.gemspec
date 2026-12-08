# frozen_string_literal: true

require_relative "lib/mm2_lag_bridge/version"

Gem::Specification.new do |spec|
  spec.name = "mm2-lag-bridge"
  spec.version = MM2LagBridge::VERSION
  spec.authors = ["Ryan Krage"]
  spec.email = ["krage.ryan@gmail.com"]
  spec.license = "Apache-2.0"
  spec.homepage = "https://github.com/rkrage/mm2-cg-sync"
  spec.summary = "Copies MirrorMaker 2's replication progress into consumer groups on the source cluster"
  spec.description = <<~DESC
    MirrorMaker 2 tracks progress in Kafka Connect's offsets topic, not in a consumer group, so consumer-group lag tools
    can't see it. mm2-lag-bridge reads the offsets MM2 has committed and commits them to a consumer group on the source
    cluster, so any lag exporter can monitor MM2.
  DESC
  spec.files = Dir["lib/**/*.rb", "exe/*", "README.md", "LICENSE"]
  spec.bindir = "exe"
  spec.executables = ["mm2-lag-bridge"]
  spec.required_ruby_version = ">= 3.1"

  spec.add_dependency "rdkafka", "~> 0.31"
end
