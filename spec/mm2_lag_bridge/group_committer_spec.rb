# frozen_string_literal: true

RSpec.describe Mm2LagBridge::GroupCommitter do
  def source(topic, partition)
    Mm2LagBridge::OffsetStore::SourcePartition.new(topic, partition)
  end

  it "commits offsets grouped by topic" do
    admin = Fakes::Admin.new

    described_class.new(admin).commit("mm2-group", source("orders", 0) => 42, source("orders", 1) => 7,
                                                   source("users", 0) => 3)

    expect(admin.calls).to eq([["mm2-group", { "orders" => { 0 => 42, 1 => 7 }, "users" => { 0 => 3 } }]])
  end

  it "raises when any partition fails" do
    admin = Fakes::Admin.new(errors: { ["orders", 1] => Rdkafka::RdkafkaError.new(25) })

    expect { described_class.new(admin).commit("mm2-group", source("orders", 0) => 1, source("orders", 1) => 2) }
      .to raise_error(Mm2LagBridge::GroupCommitter::Error, /orders-1/)
  end
end
