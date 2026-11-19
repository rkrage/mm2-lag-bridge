# frozen_string_literal: true

RSpec.describe MM2LagBridge::ConfigsStore do
  subject(:store) { described_class.new }

  def connector(name, settings = {})
    store.apply("connector-#{name}", JSON.generate("properties" => { "connector.class" => "Mirror" }.merge(settings)))
  end

  def task(name, index, partitions)
    store.apply("task-#{name}-#{index}", JSON.generate("properties" => { "task.assigned.partitions" => partitions }))
  end

  def commit(name, tasks)
    store.apply("commit-#{name}", JSON.generate("tasks" => tasks))
  end

  def partitions(*names)
    names.map do |name|
      topic, _, partition = name.rpartition("-")
      MM2LagBridge::OffsetStore::SourcePartition.new(topic, partition.to_i)
    end.to_set
  end

  it "collects every task's partitions once the tasks are committed" do
    connector("mm2")
    task("mm2", 0, "orders-0,orders-2")
    task("mm2", 1, "orders-1,user-events-3")
    commit("mm2", 2)

    expect(store.assigned_partitions("mm2")).to eq(partitions("orders-0", "orders-2", "orders-1", "user-events-3"))
  end

  it "ignores task configs that haven't been committed yet" do
    connector("mm2")
    task("mm2", 0, "orders-0")
    commit("mm2", 1)
    task("mm2", 0, "orders-0,orders-1")

    expect(store.assigned_partitions("mm2")).to eq(partitions("orders-0"))
  end

  it "only counts tasks below the committed task count" do
    connector("mm2")
    task("mm2", 0, "orders-0")
    task("mm2", 1, "orders-1")
    commit("mm2", 1)

    expect(store.assigned_partitions("mm2")).to eq(partitions("orders-0"))
  end

  it "forgets a deleted connector" do
    connector("mm2")
    task("mm2", 0, "orders-0")
    commit("mm2", 1)
    store.apply("connector-mm2", nil)

    expect(store.assigned_partitions("mm2")).to be_empty
  end

  it "keeps connectors with similar names apart" do
    task("mm2", 0, "orders-0")
    task("mm2-1", 0, "users-0")
    commit("mm2", 1)
    commit("mm2-1", 1)

    expect(store.assigned_partitions("mm2")).to eq(partitions("orders-0"))
    expect(store.assigned_partitions("mm2-1")).to eq(partitions("users-0"))
  end

  describe "#reset_policy" do
    it "defaults to earliest, like MM2" do
      connector("mm2")

      expect(store.reset_policy("mm2")).to eq("earliest")
    end

    it "prefers source.consumer.auto.offset.reset over consumer.auto.offset.reset" do
      connector("mm2", "consumer.auto.offset.reset" => "earliest", "source.consumer.auto.offset.reset" => "latest")

      expect(store.reset_policy("mm2")).to eq("latest")
    end
  end

  describe "#start_group" do
    it "is MM2's source consumer group, if set" do
      connector("mm2", "source.consumer.group.id" => "mirrormaker-legacy")

      expect(store.start_group("mm2")).to eq("mirrormaker-legacy")
    end

    it "is nil when MM2 doesn't set one" do
      connector("mm2")

      expect(store.start_group("mm2")).to be_nil
    end
  end

  it "ignores other records in the configs topic" do
    store.apply("session-key", JSON.generate("key" => "abc"))
    store.apply("target-state-mm2", JSON.generate("state" => "STARTED"))
    store.apply("commit-mm2", "not json")

    expect(store.assigned_partitions("mm2")).to be_empty
  end
end
