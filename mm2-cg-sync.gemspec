# frozen_string_literal: true

require_relative "lib/mm2_cg_sync/version"

Gem::Specification.new do |spec|
  spec.name = "mm2-cg-sync"
  spec.version = Mm2CgSync::VERSION
  spec.authors = ["mm2-cg-sync contributors"]
  spec.summary = "Copies MirrorMaker 2's replication progress into consumer groups on the source cluster"
  spec.description = <<~DESC
    MirrorMaker 2 tracks progress in Kafka Connect's offsets topic, not in a consumer group, so consumer-group lag tools
    can't see it. mm2-cg-sync reads the offsets MM2 has committed and commits them to a consumer group on the source
    cluster, so any lag exporter can monitor MM2.
  DESC
  spec.files = Dir["lib/**/*.rb", "exe/*", "README.md"]
  spec.bindir = "exe"
  spec.executables = ["mm2-cg-sync"]
  spec.required_ruby_version = ">= 3.1"

  spec.add_dependency "rdkafka", "~> 0.31"
end
