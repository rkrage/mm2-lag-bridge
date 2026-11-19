# frozen_string_literal: true

RSpec.describe Mm2LagBridge::OffsetStore do
  subject(:store) { described_class.new }

  def key(connector, topic, partition, cluster: "source")
    JSON.generate([connector, { "cluster" => cluster, "partition" => partition, "topic" => topic }])
  end

  def value(offset)
    JSON.generate("offset" => offset)
  end

  def partition(topic, number)
    Mm2LagBridge::OffsetStore::SourcePartition.new(topic, number)
  end

  it "reports the next offset to read for each partition" do
    store.apply(key("mm2", "orders", 0), value(41))
    store.apply(key("mm2", "orders", 1), value(9))

    expect(store.group_offsets("mm2")).to eq(partition("orders", 0) => 42, partition("orders", 1) => 10)
  end

  it "keeps the latest offset for a partition" do
    store.apply(key("mm2", "orders", 0), value(10))
    store.apply(key("mm2", "orders", 0), value(20))

    expect(store.group_offsets("mm2")).to eq(partition("orders", 0) => 21)
  end

  it "forgets a partition when its offset is reset (tombstone)" do
    store.apply(key("mm2", "orders", 0), value(10))
    store.apply(key("mm2", "orders", 0), nil)

    expect(store.group_offsets("mm2")).to be_empty
  end

  it "keeps connectors separate" do
    store.apply(key("local-to-global", "orders", 0), value(1))
    store.apply(key("global-to-local", "orders_global", 0), value(2))

    expect(store.group_offsets("local-to-global")).to eq(partition("orders", 0) => 2)
    expect(store.group_offsets("global-to-local")).to eq(partition("orders_global", 0) => 3)
  end

  it "returns nothing for an unknown connector" do
    expect(store.group_offsets("missing")).to eq({})
  end

  it "ignores records from other connectors' offset formats" do
    store.apply(JSON.generate(["jdbc", { "table" => "users" }]), value(5))
    store.apply(JSON.generate(["mm2", { "topic" => "orders" }]), value(5))
    store.apply("not json", value(5))
    store.apply(nil, value(5))
    store.apply(key("mm2", "orders", 0), JSON.generate("position" => 5))
    store.apply(key("mm2", "orders", 1), "not json")

    expect(store.group_offsets("mm2")).to be_empty
    expect(store.group_offsets("jdbc")).to be_empty
  end
end
