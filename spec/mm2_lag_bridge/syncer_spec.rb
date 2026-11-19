# frozen_string_literal: true

require "logger"
require "stringio"

RSpec.describe MM2LagBridge::Syncer do
  let(:log) { StringIO.new }
  let(:connectors) do
    [
      MM2LagBridge::Config::Connector.new(name: "local-to-global", group: "mm2-local-to-global", source_kafka: {}),
      MM2LagBridge::Config::Connector.new(name: "global-to-local", group: "mm2-global-to-local", source_kafka: {}),
    ]
  end
  let(:local_committer) { Fakes::Committer.new }
  let(:global_committer) { Fakes::Committer.new }
  let(:committers) { { "mm2-local-to-global" => local_committer, "mm2-global-to-local" => global_committer } }
  let(:source) { Fakes::Source.new }
  let(:seeders) do
    committers.transform_values { |committer| MM2LagBridge::Seeder.new(source: source, committer: committer) }
  end
  let(:configs_reader) { Fakes::Reader.new }

  def offset(connector, topic, partition, offset)
    key = JSON.generate([connector, { "cluster" => "source", "partition" => partition, "topic" => topic }])
    [key, offset && JSON.generate("offset" => offset)]
  end

  # Records for a connector whose single task is assigned the given partitions.
  def assignment(connector, partitions, settings = {})
    [
      ["connector-#{connector}", JSON.generate("properties" => settings)],
      ["task-#{connector}-0", JSON.generate("properties" => { "task.assigned.partitions" => partitions })],
      ["commit-#{connector}", JSON.generate("tasks" => 1)],
    ]
  end

  def p(topic, partition)
    MM2LagBridge::OffsetStore::SourcePartition.new(topic, partition)
  end

  def syncer(offsets_reader)
    described_class.new(offsets_reader: offsets_reader, configs_reader: configs_reader, connectors: connectors,
                        committers: committers, seeders: seeders, logger: Logger.new(log))
  end

  it "reads both topics in full first, then commits each connector's offsets to its own group" do
    offsets_reader = Fakes::Reader.new([
      offset("local-to-global", "orders", 0, 10),
      offset("local-to-global", "orders", 0, 41),
      offset("global-to-local", "orders_global", 3, 7),
    ])

    syncer(offsets_reader).sync(max_seconds: 5)

    expect(offsets_reader.reads).to eq([:catch_up])
    expect(configs_reader.reads).to eq([:catch_up])
    expect(local_committer.commits).to eq([["mm2-local-to-global", { ["orders", 0] => 42 }]])
    expect(global_committer.commits).to eq([["mm2-global-to-local", { ["orders_global", 3] => 8 }]])
  end

  it "only commits partitions whose offsets moved since the last commit" do
    offsets_reader = Fakes::Reader.new(
      [offset("local-to-global", "orders", 0, 10), offset("local-to-global", "orders", 1, 20)],
      [offset("local-to-global", "orders", 1, 25)],
      []
    )
    syncer = syncer(offsets_reader)

    3.times { syncer.sync(max_seconds: 5) }

    expect(offsets_reader.reads).to eq([:catch_up, 5, 5])
    expect(local_committer.commits).to eq([
      ["mm2-local-to-global", { ["orders", 0] => 11, ["orders", 1] => 21 }],
      ["mm2-local-to-global", { ["orders", 1] => 26 }],
    ])
  end

  it "doesn't commit anything for a reset (tombstoned) partition" do
    offsets_reader = Fakes::Reader.new([offset("local-to-global", "orders", 0, 10), offset("local-to-global", "orders", 0, nil)])

    syncer(offsets_reader).sync(max_seconds: 5)

    expect(local_committer.commits).to be_empty
  end

  it "retries a failed commit on the next sync and keeps syncing other connectors" do
    failing = Fakes::Committer.new(fail_times: 1)
    committers["mm2-local-to-global"] = failing
    offsets_reader = Fakes::Reader.new(
      [offset("local-to-global", "orders", 0, 10), offset("global-to-local", "orders_global", 0, 5)],
      []
    )
    syncer = syncer(offsets_reader)

    syncer.sync(max_seconds: 5)
    expect(failing.commits).to be_empty
    expect(global_committer.commits.size).to eq(1)
    expect(log.string).to include("failed to sync local-to-global", "broker unavailable")

    syncer.sync(max_seconds: 5)
    expect(failing.commits).to eq([["mm2-local-to-global", { ["orders", 0] => 11 }]])
  end

  it "warns, rather than erroring, while the group has active members, and retries" do
    not_empty = MM2LagBridge::GroupCommitter::GroupNotEmpty.new("mm2-local-to-global has active members")
    committers["mm2-local-to-global"] = Fakes::Committer.new(fail_times: 1, error: not_empty)
    syncer = syncer(Fakes::Reader.new([offset("local-to-global", "orders", 0, 10)], []))

    syncer.sync(max_seconds: 5)
    expect(log.string).to include("WARN", "mm2-local-to-global has active members")
    expect(log.string).not_to include("ERROR")

    syncer.sync(max_seconds: 5)
    expect(committers["mm2-local-to-global"].commits).to eq([["mm2-local-to-global", { ["orders", 0] => 11 }]])
  end

  it "warns, rather than erroring, while the group coordinator isn't ready, and retries" do
    not_coordinator = Rdkafka::RdkafkaError.new(16)
    committers["mm2-local-to-global"] = Fakes::Committer.new(fail_times: 1, error: not_coordinator)
    syncer = syncer(Fakes::Reader.new([offset("local-to-global", "orders", 0, 10)], []))

    syncer.sync(max_seconds: 5)
    expect(log.string).to include("WARN", "coordinator isn't ready yet (not_coordinator)")
    expect(log.string).not_to include("ERROR")

    syncer.sync(max_seconds: 5)
    expect(committers["mm2-local-to-global"].commits).to eq([["mm2-local-to-global", { ["orders", 0] => 11 }]])
  end

  describe "assigned partitions without MM2 offsets" do
    let(:source) do
      Fakes::Source.new(
        committed: { "mm2-local-to-global" => { p("orders", 2) => 30 } },
        watermarks: { p("orders", 0) => [0, 50], p("orders", 1) => [100, 500], p("orders", 3) => [0, 0] }
      )
    end
    let(:configs_reader) { Fakes::Reader.new(assignment("local-to-global", "orders-0,orders-1,orders-2,orders-3")) }

    it "seeds the ones the group has no offset for, and leaves the rest alone" do
      syncer(Fakes::Reader.new([offset("local-to-global", "orders", 0, 9)])).sync(max_seconds: 5)

      expect(local_committer.commits).to eq([
        ["mm2-local-to-global", { ["orders", 0] => 10 }],
        ["mm2-local-to-global", { ["orders", 1] => 100, ["orders", 3] => 0 }],
      ])
    end

    it "uses the connector's reset policy" do
      configs_reader = Fakes::Reader.new(
        assignment("local-to-global", "orders-1,orders-3", "source.consumer.auto.offset.reset" => "latest")
      )
      syncer = described_class.new(offsets_reader: Fakes::Reader.new, configs_reader: configs_reader,
                                   connectors: connectors, committers: committers, seeders: seeders,
                                   logger: Logger.new(log))

      syncer.sync(max_seconds: 5)

      expect(local_committer.commits).to be_empty
    end

    it "seeds each partition only once" do
      syncer = syncer(Fakes::Reader.new)

      3.times { syncer.sync(max_seconds: 5) }

      expect(local_committer.commits.size).to eq(1)
    end

    it "leaves a seeded partition to MM2's offsets once MM2 commits" do
      syncer = syncer(Fakes::Reader.new([], [offset("local-to-global", "orders", 1, 120)]))

      2.times { syncer.sync(max_seconds: 5) }

      expect(local_committer.commits.last).to eq(["mm2-local-to-global", { ["orders", 1] => 121 }])
    end
  end

  it "keeps running after a failed sync until stopped" do
    offsets_reader = Fakes::Reader.new
    def offsets_reader.catch_up
      raise "can't reach the Connect cluster"
    end
    syncer = syncer(offsets_reader)

    thread = Thread.new { syncer.run(interval_seconds: 0.05) }
    sleep 0.2
    syncer.stop
    thread.join(2)

    expect(thread).not_to be_alive
    expect(log.string.scan("sync failed").size).to be > 1
  end
end
