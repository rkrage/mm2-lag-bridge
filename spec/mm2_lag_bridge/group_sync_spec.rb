# frozen_string_literal: true

require "logger"
require "stringio"

RSpec.describe MM2LagBridge::GroupSync do
  let(:log) { StringIO.new }
  let(:offsets) { MM2LagBridge::OffsetStore.new }
  let(:configs) { MM2LagBridge::ConfigsStore.new }
  let(:committer) { Fakes::Committer.new }
  let(:source) { Fakes::Source.new }
  let(:group) do
    MM2LagBridge::Config::ConsumerGroup.new(name: "mm2-group", cluster: "local", connector_name: "local-to-global")
  end

  def group_sync(configs: Fakes::Topic.new(self.configs, true), offsets: Fakes::Topic.new(self.offsets, true),
                 committer: self.committer, halt_on_error: false)
    described_class.new(group: group, offsets: offsets, configs: configs, committer: committer,
                        seeder: MM2LagBridge::Seeder.new(source: source, committer: committer), logger: Logger.new(log),
                        halt_on_error: halt_on_error)
  end

  # An offsets-topic record: the connector mirrored up to offset (nil for a reset).
  def mirrored(topic, partition, offset, connector: "local-to-global")
    key = JSON.generate([connector, { "cluster" => "local", "partition" => partition, "topic" => topic }])
    offsets.apply(key, offset && JSON.generate("offset" => offset))
  end

  # Configs-topic records for a connector whose single task is assigned the given partitions.
  def assigned(partitions, settings = {})
    configs.apply("connector-local-to-global", JSON.generate("properties" => settings))
    configs.apply("task-local-to-global-0", JSON.generate("properties" => { "task.assigned.partitions" => partitions }))
    configs.apply("commit-local-to-global", JSON.generate("tasks" => 1))
  end

  def p(topic, partition)
    MM2LagBridge::OffsetStore::SourcePartition.new(topic, partition)
  end

  it "commits the next offset to read for each partition its connector mirrored, and ignores other connectors" do
    mirrored("orders", 0, 41)
    mirrored("orders", 0, 41, connector: "other")

    group_sync.sync

    expect(committer.commits).to eq([["mm2-group", { ["orders", 0] => 42 }]])
    expect(log.string).to include("committed 1 partition(s) to mm2-group on local")
  end

  it "only commits partitions whose offsets moved since the last commit" do
    sync = group_sync
    mirrored("orders", 0, 10)
    mirrored("orders", 1, 20)
    sync.sync
    mirrored("orders", 1, 25)
    sync.sync
    sync.sync

    expect(committer.commits).to eq([
      ["mm2-group", { ["orders", 0] => 11, ["orders", 1] => 21 }],
      ["mm2-group", { ["orders", 1] => 26 }],
    ])
  end

  it "doesn't commit anything for a reset (tombstoned) partition" do
    mirrored("orders", 0, 10)
    mirrored("orders", 0, nil)

    group_sync.sync

    expect(committer.commits).to be_empty
  end

  it "waits until its offsets topic has been read in full" do
    mirrored("orders", 0, 10)

    group_sync(offsets: Fakes::Topic.new(offsets, false)).sync

    expect(committer.commits).to be_empty
  end

  it "logs a failed commit and retries it next time" do
    committer = Fakes::Committer.new(fail_times: 1)
    sync = group_sync(configs: nil, committer: committer)
    mirrored("orders", 0, 10)

    sync.sync
    expect(log.string).to include("ERROR", "failed to sync local-to-global to mm2-group on local", "broker unavailable")

    sync.sync
    expect(committer.commits).to eq([["mm2-group", { ["orders", 0] => 11 }]])
  end

  {
    "the group has active members" => [MM2LagBridge::GroupCommitter::GroupNotEmpty.new, "mm2-group on local has active members"],
    "the group coordinator isn't ready" => [Rdkafka::RdkafkaError.new(16), "coordinator isn't ready yet (not_coordinator)"],
  }.each do |situation, (error, warning)|
    it "warns, rather than erroring, while #{situation}, and retries" do
      committer = Fakes::Committer.new(fail_times: 1, error: error)
      sync = group_sync(configs: nil, committer: committer, halt_on_error: true)
      mirrored("orders", 0, 10)

      sync.sync
      expect(log.string).to include("WARN", warning)
      expect(log.string).not_to include("ERROR")

      sync.sync
      expect(committer.commits).to eq([["mm2-group", { ["orders", 0] => 11 }]])
    end
  end

  it "raises Halt on an error when halt_on_error is set" do
    mirrored("orders", 0, 10)
    sync = group_sync(configs: nil, committer: Fakes::Committer.new(fail_times: 1), halt_on_error: true)

    expect { sync.sync }.to raise_error(MM2LagBridge::Halt, /broker unavailable/)
    expect(log.string).to include("ERROR")
  end

  describe "assigned partitions without MM2 offsets" do
    let(:source) do
      Fakes::Source.new(
        committed: { "mm2-group" => { p("orders", 2) => 30 } },
        watermarks: { p("orders", 0) => [0, 50], p("orders", 1) => [100, 500], p("orders", 3) => [0, 0] }
      )
    end

    before { assigned("orders-0,orders-1,orders-2,orders-3") }

    it "seeds the ones the group has no offset for, and leaves the rest alone" do
      mirrored("orders", 0, 9)

      group_sync.sync

      expect(committer.commits).to eq([
        ["mm2-group", { ["orders", 0] => 10 }],
        ["mm2-group", { ["orders", 1] => 100, ["orders", 3] => 0 }],
      ])
    end

    it "uses the connector's reset policy" do
      assigned("orders-1,orders-3", "source.consumer.auto.offset.reset" => "latest")

      group_sync.sync

      expect(committer.commits).to be_empty
    end

    it "seeds each partition only once" do
      sync = group_sync

      3.times { sync.sync }

      expect(committer.commits.size).to eq(1)
    end

    it "leaves a seeded partition to MM2's offsets once MM2 commits" do
      sync = group_sync
      sync.sync
      mirrored("orders", 1, 120)
      sync.sync

      expect(committer.commits.last).to eq(["mm2-group", { ["orders", 1] => 121 }])
    end

    it "doesn't seed without the connector's configs" do
      group_sync(configs: nil).sync

      expect(committer.commits).to be_empty
    end

    it "doesn't seed until the configs topic has been read in full" do
      group_sync(configs: Fakes::Topic.new(configs, false)).sync

      expect(committer.commits).to be_empty
    end
  end
end
