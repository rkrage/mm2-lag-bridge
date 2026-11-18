# frozen_string_literal: true

require "logger"
require "stringio"

RSpec.describe Mm2CgSync::Syncer do
  let(:log) { StringIO.new }
  let(:store) { Mm2CgSync::OffsetStore.new }
  let(:connectors) do
    [
      Mm2CgSync::Config::Connector.new(name: "local-to-global", group: "mm2-local-to-global", source_kafka: {}),
      Mm2CgSync::Config::Connector.new(name: "global-to-local", group: "mm2-global-to-local", source_kafka: {}),
    ]
  end
  let(:local_committer) { Fakes::Committer.new }
  let(:global_committer) { Fakes::Committer.new }
  let(:committers) { { "mm2-local-to-global" => local_committer, "mm2-global-to-local" => global_committer } }

  def record(connector, topic, partition, offset)
    key = JSON.generate([connector, { "cluster" => "source", "partition" => partition, "topic" => topic }])
    [key, offset && JSON.generate("offset" => offset)]
  end

  def syncer(reader)
    described_class.new(reader: reader, store: store, connectors: connectors, committers: committers,
                        logger: Logger.new(log))
  end

  it "reads the whole offsets topic first, then commits each connector's offsets to its own group" do
    reader = Fakes::Reader.new([
      record("local-to-global", "orders", 0, 10),
      record("local-to-global", "orders", 0, 41),
      record("global-to-local", "orders_global", 3, 7),
    ])

    syncer(reader).sync(max_seconds: 5)

    expect(reader.reads).to eq([:catch_up])
    expect(local_committer.commits).to eq([["mm2-local-to-global", { ["orders", 0] => 42 }]])
    expect(global_committer.commits).to eq([["mm2-global-to-local", { ["orders_global", 3] => 8 }]])
  end

  it "only commits partitions whose offsets moved since the last commit" do
    reader = Fakes::Reader.new(
      [record("local-to-global", "orders", 0, 10), record("local-to-global", "orders", 1, 20)],
      [record("local-to-global", "orders", 1, 25)],
      []
    )
    syncer = syncer(reader)

    3.times { syncer.sync(max_seconds: 5) }

    expect(reader.reads).to eq([:catch_up, 5, 5])
    expect(local_committer.commits).to eq([
      ["mm2-local-to-global", { ["orders", 0] => 11, ["orders", 1] => 21 }],
      ["mm2-local-to-global", { ["orders", 1] => 26 }],
    ])
  end

  it "doesn't commit anything for a reset (tombstoned) partition" do
    reader = Fakes::Reader.new([record("local-to-global", "orders", 0, 10), record("local-to-global", "orders", 0, nil)])

    syncer(reader).sync(max_seconds: 5)

    expect(local_committer.commits).to be_empty
  end

  it "retries a failed commit on the next sync and keeps syncing other connectors" do
    failing = Fakes::Committer.new(fail_times: 1)
    committers["mm2-local-to-global"] = failing
    reader = Fakes::Reader.new(
      [record("local-to-global", "orders", 0, 10), record("global-to-local", "orders_global", 0, 5)],
      []
    )
    syncer = syncer(reader)

    syncer.sync(max_seconds: 5)
    expect(failing.commits).to be_empty
    expect(global_committer.commits.size).to eq(1)
    expect(log.string).to include("failed to sync local-to-global", "broker unavailable")

    syncer.sync(max_seconds: 5)
    expect(failing.commits).to eq([["mm2-local-to-global", { ["orders", 0] => 11 }]])
  end

  it "keeps running after a failed sync until stopped" do
    reader = Fakes::Reader.new
    def reader.catch_up
      raise "can't reach the offsets cluster"
    end
    syncer = syncer(reader)

    thread = Thread.new { syncer.run(interval_seconds: 0.05) }
    sleep 0.2
    syncer.stop
    thread.join(2)

    expect(thread).not_to be_alive
    expect(log.string.scan("sync failed").size).to be > 1
  end
end
